"""
### nfe_ingest — NF-e 1: delivery batches → custody → bronze → silver (project 4, AI tax-auditor)

Design: `docs/design/0002-nfe-ai-tax-auditor.md`, `docs/design/0003-nfe-auditor-swimlanes.md`; layout ADR 0012.
Milestone 1: custody and bronze. Milestone 2: silver (`nota`, `item`, `evento`, quarantine) and the asset
`NFE_SILVER`, emitted by reconcile when every batch of the run balanced (it will start `nfe_audit`, milestone 3).

**Source:** the simulator writes delivery batches into `<LANDING_URI>/nfe/inbox/<lote>/`:
`python pipelines/nfe/simulator/gen_nfe.py --n 2700 --sujo --data-anomaly-rate 0.01 --fiscal-anomaly-rate 0.03
--import-rate 0.02 --return-rate 0.02` (ground truth goes to
`nfe/truth/`, never read here; `python -m pipelines.nfe.gates.silver_truth` compares it with the silver).

**No schedule yet**, created **paused**: SeaweedFS and Spark are on-demand services, so a schedule would fail
whenever they are off. The owner triggers it; a schedule comes with `lab start|stop`. A run with nothing new ends
in seconds: claim exits 99 and everything downstream is skipped.

| Step | Script (`pipelines.nfe.*`) | Writes |
|---|---|---|
| preflight | `nfe00_preflight` | `audit.health_check` (S3, Spark, metastore, disks, landing floor, inbox, obs.) |
| claim | `nfe01_claim` | inbox → `custody/` (atomic rename), `ctrl.delivery_batch` / `delivery_file` (sha256) |
| bronze | `nfe02_bronze` | `nfe_bronze.xml_raw` (one row per XML, per batch), `audit.delta_table_stats` |
| silver | `nfe03_silver` | `nfe_silver.nota` / `item` / `evento` / `arquivo` (outcome per file), `audit.quarantine` |
| reconcile | `nfe04_reconcile` | RECONCILED (bronze = nota + evento + quarantine + resend), budget, `NFE_SILVER` |
| finalize | `commons.finalize_run` | closes `audit.pipeline_run`, run metrics; fails if the run failed |

Every task logs JSON events (Loki, `audit.log_event`), records itself in `audit.task_run`, pushes metrics to the
Pushgateway, evaluates data-quality checks (`audit.dq_event`) and is a span of the run's trace (Tempo).
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG

REPO = Path(__file__).resolve().parents[2]          # the DAG folder is a symlink into the repository
sys.path.insert(0, str(REPO))
from pipelines.commons.airflow_callbacks import close_running_attempt  # noqa: E402
from pipelines.commons.airflow_ops import TracedBashOperator  # noqa: E402
from pipelines.commons.assets import NFE_SILVER  # noqa: E402

PY = Path.home() / ".envs" / "env-data" / "bin" / "python"
ENV = {"PYTHONUNBUFFERED": "1"}                     # stream task output to the Airflow log while it runs


def step(task_id: str, module: str, args: str = "", *, timeout_min: int = 30, retries: int = 1,
         **kw) -> TracedBashOperator:
    return TracedBashOperator(
        task_id=task_id,
        bash_command=f"{PY} -m {module} {args}".strip(),
        cwd=str(REPO), env=ENV, append_env=True,
        skip_on_exit_code=99,
        retries=retries, execution_timeout=timedelta(minutes=timeout_min),
        **kw,
    )


with DAG(
    dag_id="nfe_ingest",
    dag_display_name="NF-e 1 · ingest (inbox → custody → bronze → silver)",
    description="NF-e delivery batches: atomic claim into custody, sha256 per file, raw XML to Delta bronze, "
                "typed notes/items/events to silver with quarantine",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,          # one writer of ctrl.delivery_* and of the custody folders at a time (ADR 0012 §4)
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "lambda",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": close_running_attempt,
        "on_retry_callback": close_running_attempt,
    },
    tags=["nfe", "spark", "delta", "bronze", "silver", "auditor"],
) as dag:
    preflight = step("preflight", "pipelines.nfe.nfe00_preflight", timeout_min=5, retries=0)
    claim = step("claim", "pipelines.nfe.nfe01_claim", timeout_min=30)
    # the cluster's single Spark slot is shared with RFB: the two never run Spark at the same time (ADR 0012 §6)
    bronze = step("bronze", "pipelines.nfe.nfe02_bronze", timeout_min=60, pool="rfb_spark")
    silver = step("silver", "pipelines.nfe.nfe03_silver", timeout_min=90, pool="rfb_spark")
    # none_failed_min_one_success: skipped when claim found nothing (bronze and silver skipped too), runs after a claim
    # that only rejected batches (nothing waiting) so the rejection BLOCK is raised. The asset is emitted on success.
    reconcile = step("reconcile", "pipelines.nfe.nfe04_reconcile", timeout_min=20,
                     trigger_rule="none_failed_min_one_success", outlets=[NFE_SILVER])
    finalize = step("finalize", "pipelines.commons.finalize_run", "--pipeline nfe", timeout_min=5, retries=0,
                    trigger_rule="all_done")
    preflight >> claim >> bronze >> silver >> reconcile
    claim >> reconcile
    reconcile >> finalize
