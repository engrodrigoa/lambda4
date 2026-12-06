"""
### rtc_ref — official cClassTrib tables (Receita tax calculator) → ref_rtc → bridge to the LC 214 → cited explanations

Ported from datalabs (ADRs 0019, 0021, 0022) for coherence with the LC 214 RAG of lambda4 (ADR 0007). Not extended:
the NF-e adherence models stay in the portfolio (lambda4 has no NF-e), and the dbt layer is a set of views
(`pipelines/rtc/views.sql`: `rtc.rtc_cclasstrib`, `rtc.rtc_percentual_reducao`, `rtc.br_cclasstrib_lc214`).

**Schedule:** daily 06:20 **or** when the LC 214 served in Postgres changes (asset from `lc214_rag.load_postgres`).

| Task | Module | What it does |
|---|---|---|
| fetch_source | `rtc.rtc01_fetch` | `git ls-remote` (same sha → 99), sparse fetch of the Flyway scripts, replay in SQLite, contract → lake `landing/rtc/` |
| load_reference | `rtc.rtc02_load` | raw copy into `ref_rtc` in ONE transaction + `ctrl.rtc_carga`; re-creates the `rtc.*` views; emits `RTC_REF` (NF-e auditor) when a version was loaded |
| link_lc214 | `rtc.rtc03_lc214` | each legal reference → LC 214 provisions with the RAG's own citation parser (no LLM) |
| explain | `rtc.rtc04_explain` | a cited explanation per cClassTrib by the local LLM, behind the lc06 barriers; incremental by fingerprint, bounded by `RTC_EXPLAIN_MAX_MINUTES` per run; gated vs `explain_baseline.yml` |
| finalize | `commons.finalize_run` | closes the run in audit, run metrics; fails a failed run |
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, AssetOrTimeSchedule, CronTriggerTimetable, Param

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
from pipelines.commons.airflow_callbacks import close_running_attempt  # noqa: E402
from pipelines.commons.airflow_ops import TracedBashOperator  # noqa: E402
from pipelines.commons.assets import LC214_SERVING, RTC_REF  # noqa: E402

PY = Path.home() / ".envs" / "env-ai" / "bin" / "python"
ENV = {"PYTHONUNBUFFERED": "1", "HF_HOME": "/mnt/datalake/models/hf", "HF_HUB_OFFLINE": "1",
       "TOKENIZERS_PARALLELISM": "false", "LC214_LAKE": "file:///mnt/datalake/lake",
       "RTC_LAKE": "file:///mnt/datalake/lake"}
FORCE = "{{ '--force' if params.force else '' }}"


def script(task_id: str, module: str, args: str = "", *, layer: str, timeout_min: int = 10, **kw) -> TracedBashOperator:
    return TracedBashOperator(
        task_id=task_id,
        bash_command=f"{PY} -m pipelines.commons.run_script --pipeline rtc --task {task_id} --layer {layer} "
                     f"-- {module} {args}".strip(),
        cwd=str(REPO), env=ENV, append_env=True, skip_on_exit_code=99,
        execution_timeout=timedelta(minutes=timeout_min), **kw)


with DAG(
    dag_id="rtc_ref",
    description="Official cClassTrib tables -> ref_rtc -> bridge to the LC 214 -> cited explanations (local LLM)",
    doc_md=__doc__,
    start_date=datetime(2026, 11, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("20 6 * * *", timezone="America/Sao_Paulo"),
                                 assets=[LC214_SERVING]),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    params={"force": Param(False, type="boolean", description="rebuild the current sha, the bridge and every "
                                                               "explanation (CPU: hours)")},
    default_args={"owner": "lambda", "retries": 0, "on_failure_callback": close_running_attempt,
                  "on_retry_callback": close_running_attempt},
    tags=["rtc", "cclasstrib", "lc214", "reference", "ollama"],
) as dag:
    fetch = script("fetch_source", "pipelines.rtc.rtc01_fetch", FORCE, layer="landing", retries=2,
                   retry_delay=timedelta(minutes=10))
    # emits RTC_REF only when a table version was loaded: an unchanged source exits 99 and a skipped task emits nothing
    load = script("load_reference", "pipelines.rtc.rtc02_load", FORCE, layer="bronze", trigger_rule="none_failed",
                  outlets=[RTC_REF])
    link = script("link_lc214", "pipelines.rtc.rtc03_lc214", FORCE, layer="ai", trigger_rule="none_failed")
    explain = script("explain", "pipelines.rtc.rtc04_explain", f"--gate {FORCE}", layer="ai",
                     trigger_rule="none_failed", pool="lc214_llm", timeout_min=120)
    finalize = TracedBashOperator(task_id="finalize", bash_command=f"{PY} -m pipelines.commons.finalize_run "
                                  "--pipeline rtc", cwd=str(REPO), env=ENV, append_env=True,
                                  trigger_rule="all_done", execution_timeout=timedelta(minutes=5))
    fetch >> load >> link >> explain >> finalize
