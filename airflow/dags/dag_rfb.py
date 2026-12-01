"""
### rfb_pipeline — Receita Federal CNPJ open data, landing → bronze → silver (SCD2) → gold, on Spark + Delta

**Trigger:** manual. `ref_month` (YYYY-MM) is required, with no default. Months are applied in order and the first one
must be `RFB_START_MONTH` (2026-07): `preflight` BLOCKs any other month before anything is downloaded, so a month
queued behind a failed one stops there. On the intermediate months of a backfill, turn `refresh_atual` off: the
`*_atual` tasks are skipped (the next month would overwrite them) and maintenance still runs.

| Step | Script | Writes |
|---|---|---|
| preflight | `pipelines.rfb.rfb00_preflight` | `audit.health_check` (S3, Spark, disks); BLOCKs a month out of order |
| landing | `pipelines.rfb.rfb01_download` | ZIPs on the landing disk, `ctrl.download_ref` / `download_file` |
| `<entity>.extract` | `pipelines.rfb.rfb02_extract` | record-aligned UTF-8 chunks on the SSD scratch + manifest |
| `<entity>.bronze` | `pipelines.rfb.rfb03_bronze` | `rfb_bronze.<entity>` (Delta, raw strings, by `_ref_month`) |
| `<entity>.silver` | `pipelines.rfb.rfb04_silver` | `rfb_silver.<entity>_hist` (SCD2) or code lists (SCD1) |
| `gold.*` | `pipelines.rfb.rfb05_gold` | `rfb_gold.*`: dims, *_atual, fato_mudanca_cadastral, agg |
| maintenance | `pipelines.rfb.rfb06_maintenance` | OPTIMIZE + VACUUM + `audit.delta_table_stats` |
| finalize | `pipelines.commons.finalize_run` | closes `audit.pipeline_run`, run metrics; fails if the run failed |

Every task logs JSON events (Loki, `audit.log_event`), records itself in `audit.task_run`, pushes metrics to the
Pushgateway and evaluates data-quality checks (`audit.dq_event`, BLOCK stops the task, WARN continues).
Exit code 99 = nothing to do (e.g. month not published yet) → the task is **skipped**, not failed.

**Traces:** every task is a span in one trace per run (Tempo, trace id = md5(run_id)); each process also receives
Airflow's own `worker.<task>` span as `TRACEPARENT`, and our span links to it.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, Param, TaskGroup

REPO = Path(__file__).resolve().parents[2]          # the DAG folder is a symlink into the repository
sys.path.insert(0, str(REPO))
from pipelines.commons.airflow_callbacks import close_running_attempt  # noqa: E402
from pipelines.commons.airflow_ops import TracedBashOperator  # noqa: E402

PY = Path.home() / ".envs" / "env-data" / "bin" / "python"
ENV = {
    "SPARK_HOME": "/opt/spark",
    "SPARK_CONF_DIR": "/etc/spark",
    "PYSPARK_PYTHON": str(PY),
    "PYTHONUNBUFFERED": "1",            # stream task output to the Airflow log while it runs
}
REF = "{{ params.ref_month }}"
SKIP_ATUAL = "{{ '' if params.refresh_atual else '--skip-atual' }}"
LANES = ("estabelecimentos", "empresas", "socios", "simples", "domains")
CRITICAL_PATH = "estabelecimentos"      # largest entity: scheduled first inside the pools
SILVER_TABLE = {"estabelecimentos": "estabelecimento_hist", "empresas": "empresa_hist", "socios": "socio_hist",
                "simples": "simples_hist", "domains": "code_lists"}
GOLD_TARGETS = ("estabelecimento_atual", "socio_atual", "fato_mudanca_cadastral", "agg_estabelecimentos_mensal")


def asset(layer: str, table: str) -> Asset:
    return Asset(name=f"rfb_{layer}.{table}", uri=f"lambda://rfb/{layer}/{table}")


def step(task_id: str, module: str, args: str, *, pool: str = "default_pool", timeout_min: int = 60,
         retries: int = 1, priority: int = 1, outlets: list | None = None, **kw) -> BashOperator:
    return TracedBashOperator(
        task_id=task_id,
        bash_command=f"{PY} -m {module} {args}".strip(),
        cwd=str(REPO), env=ENV, append_env=True,
        skip_on_exit_code=99,
        pool=pool, priority_weight=priority,
        retries=retries, execution_timeout=timedelta(minutes=timeout_min),
        outlets=outlets or [],
        **kw,
    )


with DAG(
    dag_id="rfb_pipeline",
    description="RFB CNPJ: landing -> bronze -> silver (SCD2) -> gold on Spark + Delta, observability first",
    doc_md=__doc__,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,          # one month at a time: SCD2 needs ordered months
    max_active_tasks=4,
    dagrun_timeout=timedelta(hours=8),
    params={
        # no default on purpose: a one-click trigger must not load whatever month was the default
        "ref_month": Param(type="string", pattern=r"^[0-9]{4}-[0-9]{2}$",
                           description="Reference month to load (YYYY-MM), in order from RFB_START_MONTH"),
        "refresh_atual": Param(True, type="boolean",
                               description="Rebuild estabelecimento_atual and socio_atual (turn off on the "
                                           "intermediate months of a backfill, on for the last one)"),
    },
    default_args={
        "owner": "lambda",
        "retries": 1,
        "retry_delay": timedelta(minutes=3),
        "on_failure_callback": close_running_attempt,
        "on_retry_callback": close_running_attempt,
    },
    tags=["rfb", "lakehouse", "spark", "delta", "scd2"],
) as dag:
    preflight = step("preflight", "pipelines.rfb.rfb00_preflight", f"--ref-month {REF}", timeout_min=5, retries=0)
    landing = step("landing", "pipelines.rfb.rfb01_download", f"--ref-month {REF}", timeout_min=180, retries=2,
                   retry_delay=timedelta(minutes=10))
    preflight >> landing

    silver_done = {}
    for lane in LANES:
        prio = 10 if lane == CRITICAL_PATH else 1
        with TaskGroup(group_id=lane, tooltip=f"{lane}: extract -> bronze -> silver"):
            extract = step("extract", "pipelines.rfb.rfb02_extract", f"--ref-month {REF} --entity {lane}",
                           pool="rfb_extract", timeout_min=45, priority=prio)
            bronze = step("bronze", "pipelines.rfb.rfb03_bronze", f"--ref-month {REF} --entity {lane}",
                          pool="rfb_spark", timeout_min=90, priority=prio,
                          outlets=[asset("bronze", lane)])
            silver = step("silver", "pipelines.rfb.rfb04_silver", f"--ref-month {REF} --entity {lane}",
                          pool="rfb_spark", timeout_min=150, priority=prio,
                          outlets=[asset("silver", SILVER_TABLE[lane])])
            landing >> extract >> bronze >> silver
        silver_done[lane] = silver

    with TaskGroup(group_id="gold", tooltip="consumption tables, built as of the month"):
        dims = step("dims", "pipelines.rfb.rfb05_gold", f"--ref-month {REF} --target dims", pool="rfb_spark",
                    timeout_min=20, outlets=[asset("gold", "dims")])
        silver_done["domains"] >> dims
        gold = {}
        for target in GOLD_TARGETS:
            gold[target] = step(target, "pipelines.rfb.rfb05_gold", f"--ref-month {REF} --target {target} {SKIP_ATUAL}",
                                pool="rfb_spark", timeout_min=90, outlets=[asset("gold", target)])
        needs = {
            "estabelecimento_atual": ["estabelecimentos", "empresas", "simples"],
            "socio_atual": ["socios", "empresas"],
            "fato_mudanca_cadastral": ["estabelecimentos", "empresas", "socios", "simples"],
            "agg_estabelecimentos_mensal": ["estabelecimentos", "empresas", "simples"],
        }
        for target, lanes in needs.items():
            [silver_done[lane] for lane in lanes] >> gold[target]
            dims >> gold[target]

    # not all_success: skipped *_atual tasks must not skip the VACUUM; if everything was skipped, so is this
    maintenance = step("maintenance", "pipelines.rfb.rfb06_maintenance", f"--ref-month {REF}", pool="rfb_spark",
                       timeout_min=120, trigger_rule="none_failed_min_one_success")
    finalize = step("finalize", "pipelines.commons.finalize_run", "--pipeline rfb", timeout_min=5, retries=0,
                    trigger_rule="all_done")
    list(gold.values()) >> maintenance >> finalize
