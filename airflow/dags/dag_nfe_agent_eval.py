"""
### nfe_agent_eval — NF-e 3: the bounded agent's golden set (project 4, AI tax-auditor, milestone 5)

Design: `docs/design/0003-nfe-auditor-swimlanes.md` (milestone 5); ADR 0015 (intents, query catalog, fact pack,
guards, seal, degraded mode).

**Schedule:** weekly, Monday 07:30 (after `lc214_rag` starts: both use the single slot of pool `lc214_llm`, so the
two never load models on the CPU at the same time). Created **paused**; `catchup=False`. Reads the Delta gold through
DuckDB (no Spark), so SeaweedFS must be up; the LLM pass needs Ollama (both on-demand services).

| Step | Script | Writes |
|---|---|---|
| eval | `pipelines.nfe.agent.eval` | `ai.nfe_agent_eval` (case x pass); answers in `ai.nfe_report` / `_trace` |
| finalize | `commons.finalize_run` | closes `audit.pipeline_run`; fails if the run failed |

Two passes over `pipelines/nfe/agent/golden_set.yml`: LLM off (every answerable case must give a template report)
and LLM on (the model's narratives). BLOCK on routing, outcome or seal, unsourced numbers / citations / rules in a
final text, an unstable fact pack sha, an unfilled slot, or an LLM acceptance below the baseline of
`agent_baseline.yml` minus the tolerance. Ollama down: WARN `nfe.agent_llm_unavailable`, the template pass gates.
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

PY = Path.home() / ".envs" / "env-data" / "bin" / "python"
ENV = {"PYTHONUNBUFFERED": "1"}

with DAG(
    dag_id="nfe_agent_eval",
    dag_display_name="NF-e 3 · agent golden set (LLM off + on)",
    description="NF-e bounded agent: golden requests through agent.answer(), template and LLM passes, guards, seal, "
                "fact pack stability, LLM acceptance against the per-model baseline",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    schedule="30 7 * * 1",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args={
        "owner": "lambda",
        "retries": 0,
        "on_failure_callback": close_running_attempt,
        "on_retry_callback": close_running_attempt,
    },
    tags=["nfe", "agent", "llm", "golden", "auditor"],
) as dag:
    evaluate = TracedBashOperator(
        task_id="eval", bash_command=f"{PY} -m pipelines.nfe.agent.eval", cwd=str(REPO), env=ENV, append_env=True,
        skip_on_exit_code=99, pool="lc214_llm", execution_timeout=timedelta(minutes=150))
    finalize = TracedBashOperator(
        task_id="finalize", bash_command=f"{PY} -m pipelines.commons.finalize_run --pipeline nfe", cwd=str(REPO),
        env=ENV, append_env=True, trigger_rule="all_done", execution_timeout=timedelta(minutes=5))
    evaluate >> finalize
