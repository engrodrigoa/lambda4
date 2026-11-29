"""
### lc214_rag — LC 214/2025 legislation RAG: PDF → silver → Postgres + pgvector → retrieval gate → answer gate

lambda4's full-scale study version of the datalabs LC 214 RAG (ADR 0007; models chosen on this CPU in ADR 0008).
**Schedule:** Mondays 06:40 (America/Sao_Paulo). Most weeks the law did not change and every data step exits 99
(skipped = "my output is up to date"); the health checks and the retrieval gate run anyway (they are checks).

| Task | Module | What it proves / writes |
|---|---|---|
| preflight | `lc214.preflight` | datalake mounted, pgvector + `ai.*` tables, embedding model cached, Ollama (WARN) |
| extract_source | `lc214.lc01_extract` | Câmara PDF, structural source contract, sha256 version → lake `landing/` + `bronze/` |
| parse_dispositivos | `lc214.lc02_parse` | one row per provision, invariants I1–I5, `known_anomalies.yml` → `silver/` |
| build_chunks | `lc214.lc03_chunks` | small-to-big chunks ≤ 512 tokens (real tokenizer) → `silver/` |
| golden_contract | `lc214.golden` | labels G1–G6 against the current law, router R1–R3 |
| load_postgres | `lc214.lc04_load` | `ai.lc214_dispositivo` / `ai.lc214_artigo` (upsert + orphan delete, one tx, guards) |
| embed_chunks | `lc214.lc04_embed` | `ai.lc214_chunk` by set difference (guards: estimated chunks, store shrink) |
| health_checks | `lc214.health` | content parity by hash, single version, vector parity (BLOCK); gate liveness (WARN) |
| evaluate_retrieval | `lc214.lc05_eval` | golden set through the real retriever, gated vs `eval_baseline.yml` (fingerprint checked) |
| generate_answers | `lc214.lc06_generate` | `golden_scope` phrasings through the LLM, gated vs `answer_baseline.yml`; a trace per answer |
| trace_retention | `lc214.trace --prune` | `ai.lc214_trace` older than 90 days |
| finalize | `commons.finalize_run` | closes `audit.pipeline_run`, run metrics (Prometheus alert `LC214RagStale`); fails a failed run |

Trigger rules: NONE_FAILED after the data steps (a skipped upstream still lets a parser/chunker bump apply; a failed
one stops everything after it). The gates are ordinary tasks: exit 1 fails the run (alert once, on the root cause).
Params: `force` re-parses/re-chunks and regenerates; `golden_scope` = dev (11 phrasings, the weekly gate) | full
(every generated phrasing, hours on CPU: a manual run); `pdf` = local PDF when the Câmara site is down.
Pool `lc214_llm` (1 slot): embedding + generation never compete for the 8 threads with another heavy AI task.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, Param

REPO = Path(__file__).resolve().parents[2]          # the DAG folder is a symlink into the repository
sys.path.insert(0, str(REPO))
from pipelines.commons.airflow_callbacks import close_running_attempt  # noqa: E402
from pipelines.commons.airflow_ops import TracedBashOperator  # noqa: E402
from pipelines.commons.assets import LC214_SERVING, LC214_SILVER  # noqa: E402

PY = Path.home() / ".envs" / "env-ai" / "bin" / "python"      # torch CPU + sentence-transformers + psycopg2
ENV = {
    "PYTHONUNBUFFERED": "1",
    "HF_HOME": "/mnt/datalake/models/hf",
    "HF_HUB_OFFLINE": "1",              # models are downloaded on purpose, never inside a run (preflight checks)
    "HF_HUB_DISABLE_TELEMETRY": "1",
    "TOKENIZERS_PARALLELISM": "false",
    "LC214_LAKE": "file:///mnt/datalake/lake",
}
FORCE = "{{ '--force' if params.force else '' }}"
PDF = "{{ ('--pdf ' ~ params.pdf) if params.pdf else '' }}"
# dev = the weekly gate (11 phrasings vs answer_baseline.yml, skipped when this fingerprint was already gated);
# full = a measurement of every generated phrasing (no gate: the baseline is the dev subset's; report in the lake)
SCOPE = "{{ '--dev --once --gate' if params.golden_scope == 'dev' else '' }}"
NONE_FAILED = "none_failed"


def script(task_id: str, module: str, args: str = "", *, layer: str, timeout_min: int = 15, **kw) -> TracedBashOperator:
    """A datalabs-style CLI (exit 0 / 99 / other) run as a TaskRun by pipelines.commons.run_script."""
    return TracedBashOperator(
        task_id=task_id,
        bash_command=f"{PY} -m pipelines.commons.run_script --pipeline lc214 --task {task_id} --layer {layer} "
                     f"-- {module} {args}".strip(),
        cwd=str(REPO), env=ENV, append_env=True, skip_on_exit_code=99,
        execution_timeout=timedelta(minutes=timeout_min), **kw)


def module(task_id: str, mod: str, *, timeout_min: int = 10, **kw) -> TracedBashOperator:
    """A lambda4-native TaskRun module (preflight, health, finalize)."""
    return TracedBashOperator(
        task_id=task_id, bash_command=f"{PY} -m {mod}", cwd=str(REPO), env=ENV, append_env=True,
        skip_on_exit_code=99, execution_timeout=timedelta(minutes=timeout_min), **kw)


with DAG(
    dag_id="lc214_rag",
    description="LC 214/2025 RAG: versioned PDF -> provisions -> chunks -> pgvector -> retrieval gate -> answer gate",
    doc_md=__doc__,
    start_date=datetime(2026, 11, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    schedule="40 6 * * 1",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=8),
    params={
        "force": Param(False, type="boolean", description="re-parse and re-chunk the current version, regenerate"),
        "golden_scope": Param("dev", enum=["dev", "full"],
                              description="generate_answers: dev = 11 phrasings, skipped when already gated "
                                          "(weekly); full = every generated phrasing (hours on CPU)"),
        "pdf": Param(None, type=["null", "string"],
                     description="Optional: local PDF path when the Câmara site is down (empty = download)"),
    },
    default_args={
        "owner": "lambda",
        "retries": 0,                   # deterministic steps: a retry repeats the same failure (the gates above all)
        "on_failure_callback": close_running_attempt,
        "on_retry_callback": close_running_attempt,
    },
    tags=["lc214", "rag", "ai", "pgvector", "ollama", "quality-gate"],
) as dag:
    preflight = module("preflight", "pipelines.lc214.preflight", timeout_min=5)
    extract = script("extract_source", "pipelines.lc214.lc01_extract", PDF, layer="landing", retries=2,
                     retry_delay=timedelta(minutes=10))
    parse = script("parse_dispositivos", "pipelines.lc214.lc02_parse", FORCE, layer="silver",
                   trigger_rule=NONE_FAILED)
    chunk = script("build_chunks", "pipelines.lc214.lc03_chunks", f"--tokens tokenizer {FORCE}", layer="silver",
                   trigger_rule=NONE_FAILED, outlets=[LC214_SILVER], timeout_min=20)
    golden = script("golden_contract", "pipelines.lc214.golden", layer="quality", trigger_rule=NONE_FAILED,
                    timeout_min=5)
    load = script("load_postgres", "pipelines.lc214.lc04_load", layer="ai", trigger_rule=NONE_FAILED,
                  outlets=[LC214_SERVING])
    # a model change re-embeds every chunk: minutes on CPU with the large models (ADR 0008 has the measurements)
    embed = script("embed_chunks", "pipelines.lc214.lc04_embed", layer="ai", trigger_rule=NONE_FAILED,
                   pool="lc214_llm", timeout_min=90)
    health = module("health_checks", "pipelines.lc214.health", trigger_rule=NONE_FAILED, timeout_min=5)
    evaluate = script("evaluate_retrieval", "pipelines.lc214.lc05_eval", layer="quality", trigger_rule=NONE_FAILED,
                      pool="lc214_llm", timeout_min=30)
    generate = script("generate_answers", "pipelines.lc214.lc06_generate", f"--golden {SCOPE} {FORCE}",
                      layer="quality", trigger_rule=NONE_FAILED, pool="lc214_llm", timeout_min=420)
    retention = script("trace_retention", "pipelines.lc214.trace", "--prune 90", layer="ctrl",
                       trigger_rule=NONE_FAILED, timeout_min=5)
    finalize = module("finalize", "pipelines.commons.finalize_run --pipeline lc214", trigger_rule="all_done",
                      timeout_min=5)

    preflight >> extract >> parse >> chunk >> [golden, load, embed]
    [load, embed] >> health
    [health, golden] >> evaluate >> generate >> retention >> finalize
