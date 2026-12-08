"""
### nfe_audit — NF-e 2: reference sync → L0/L1 audit → findings gate → gold (project 4, AI tax-auditor)

Design: `docs/design/0003-nfe-auditor-swimlanes.md` §2; findings model ADR 0013; rule catalog ADR 0014.
Milestones 3c (audit, gate) and 4 (gold).

**Trigger:** the asset `NFE_SILVER` (a delivery batch reconciled by `nfe_ingest`) **or** `RTC_REF` (a new RTC load by
`rtc_ref`). Created **paused**: SeaweedFS and Spark are on-demand services; the owner unpauses or triggers it.
`catchup=False`. The scope comes from state, not from the trigger: new or reloaded batches, items touched by a new
RTC table version, or everything after a new rule set version (`pipelines.nfe.audit_model.plan_scope`). Nothing
pending: the audit exits 99 and the gate is skipped; the gold still runs and exits 99 when no audit run is left
for it.

| Step | Script (`pipelines.nfe.*`) | Writes |
|---|---|---|
| preflight | `nfe00_preflight` | `audit.health_check` (S3, Spark, metastore, disks) |
| ref_sync | `nfe05_ref_sync` | `nfe_ref.rtc_*` (SCD2 by version, parity BLOCK), `rate_seed`, rule set; 99 = unchanged |
| audit | `nfe06_audit` | `nfe_findings.finding` (one MERGE: insert + supersede), `rule_coverage`, `audit_batch` |
| gate | `gates.findings_truth` | `nfe_eval.findings_gate`, promotes the rule set on a pass, emits `NFE_FINDINGS` |
| gold | `nfe07_gold` | `nfe_gold.*` marts, batch index, Postgres serving copy; Δ recomputed; emits `NFE_GOLD` |
| finalize | `commons.finalize_run` | closes `audit.pipeline_run`, run metrics; fails if the run failed |

A fiscal finding is not a failure: a run with a thousand critical findings is green. The run fails on a broken
reference (parity, overlap), an engine that skipped an item (coverage balance) or a gate that missed a planted
anomaly or flagged a clean item (the rule set is then not promoted, `NFE_FINDINGS` is not emitted and the gold
does not run: it keeps its last good build), or a gold that does not reconcile with silver.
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
from pipelines.commons.assets import NFE_FINDINGS, NFE_GOLD, NFE_SILVER, RTC_REF  # noqa: E402

PY = Path.home() / ".envs" / "env-data" / "bin" / "python"
ENV = {"PYTHONUNBUFFERED": "1"}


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
    dag_id="nfe_audit",
    dag_display_name="NF-e 2 · audit (reference → L0/L1 findings → gate → gold)",
    description="NF-e auditor: RTC mirror in Delta, deterministic rules over silver items, findings append-only with "
                "supersede, gate against the ground truth, risk marts reconciled with silver",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("America/Sao_Paulo")),
    schedule=(NFE_SILVER | RTC_REF),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,          # one writer of nfe_findings (one MERGE per run, ADR 0013 §4)
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "lambda",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": close_running_attempt,
        "on_retry_callback": close_running_attempt,
    },
    tags=["nfe", "spark", "delta", "findings", "auditor"],
) as dag:
    preflight = step("preflight", "pipelines.nfe.nfe00_preflight", timeout_min=5, retries=0)
    # Spark tasks share the cluster's single slot with RFB and nfe_ingest (ADR 0012 §6)
    ref_sync = step("ref_sync", "pipelines.nfe.nfe05_ref_sync", timeout_min=20, pool="rfb_spark")
    # none_failed: runs after a ref_sync that found nothing new (exit 99, skipped), not after a failed one
    audit = step("audit", "pipelines.nfe.nfe06_audit", timeout_min=60, pool="rfb_spark", trigger_rule="none_failed")
    gate = step("gate", "pipelines.nfe.gates.findings_truth", timeout_min=20, pool="rfb_spark",
                outlets=[NFE_FINDINGS])
    # none_failed: after a gate skipped because nothing was audited (pending gold work still runs), never after a
    # failed gate (an unpromoted rule set never reaches the gold, ADR 0013 §6)
    gold = step("gold", "pipelines.nfe.nfe07_gold", timeout_min=30, pool="rfb_spark", trigger_rule="none_failed",
                outlets=[NFE_GOLD])
    finalize = step("finalize", "pipelines.commons.finalize_run", "--pipeline nfe", timeout_min=5, retries=0,
                    trigger_rule="all_done")
    preflight >> ref_sync >> audit >> gate >> gold >> finalize
