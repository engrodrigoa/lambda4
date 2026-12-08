"""Data-quality checks: the ONE place where a check's severity is decided.

BLOCK  = the failure would produce a wrong model: the task stops (exit 1).
WARN   = record it (audit.dq_event, log, metric, alert) and keep going.

A check must be registered here before it can be evaluated (`TaskRun.check` raises KeyError otherwise), so moving a
check from WARN to BLOCK is a one-line change, reviewed in git.
"""
from __future__ import annotations

from enum import StrEnum


class Severity(StrEnum):
    WARN = "WARN"
    BLOCK = "BLOCK"


SEVERITY: dict[str, Severity] = {
    # landing (downloads)
    "landing.source_published": Severity.WARN,          # month not published yet -> task skipped (exit 99)
    "landing.contract_files_present": Severity.BLOCK,   # bronze needs the whole month (37 files)
    "landing.free_space": Severity.WARN,                # landing disk may not fit the month
    "landing.size_vs_previous_month": Severity.WARN,    # total bytes deviate from the previous month
    # extract (zip -> chunked UTF-8 CSV on scratch)
    "extract.source_files_present": Severity.BLOCK,     # every ZIP of the entity is in the landing zone
    "extract.free_space": Severity.WARN,                # scratch may not fit the uncompressed entity
    "extract.unbalanced_quote_lines": Severity.WARN,    # physical lines quarantined by the record splitter
    # bronze
    "bronze.landing_complete": Severity.BLOCK,          # ctrl.download_ref says the month is DOWNLOADED
    "bronze.extract_manifest_present": Severity.BLOCK,  # extract finished for this entity and month
    "bronze.rows_nonzero": Severity.BLOCK,
    "bronze.rows_match_source": Severity.BLOCK,         # rows written + rows quarantined == records extracted
    "bronze.rows_vs_previous_month": Severity.WARN,
    "bronze.quarantine_rate": Severity.WARN,
    # preflight (infra health before touching data)
    "preflight.s3": Severity.BLOCK,                     # SeaweedFS S3 answers with the lake credentials
    "preflight.spark_master": Severity.BLOCK,           # standalone master ALIVE with at least one worker
    "preflight.metastore": Severity.BLOCK,              # Hive metastore DB reachable (table names)
    "preflight.datalake_mounted": Severity.BLOCK,       # /mnt/datalake (SeaweedFS volumes) is a mountpoint
    "preflight.landing_mounted": Severity.BLOCK,        # landing disk mounted
    "preflight.month_order": Severity.BLOCK,            # silver can apply this month (baseline, order, no gap)
    "preflight.free_space": Severity.WARN,              # scratch / datalake / landing above their floors
    "preflight.observability": Severity.WARN,           # Loki, Pushgateway, audit DB (degraded, not blocking)
    # silver
    "silver.bronze_month_present": Severity.BLOCK,      # bronze partition for the month exists (watermark DONE)
    "silver.month_order": Severity.BLOCK,               # SCD2 must apply months in order
    "silver.natural_key_unique": Severity.BLOCK,        # after dedup: one row per natural key
    "silver.duplicates_removed": Severity.WARN,         # exact duplicate rows in the source (dropped, counted)
    "silver.conflicting_duplicates": Severity.WARN,     # same key, different values (winner kept, rest quarantined)
    "silver.invalid_dates": Severity.WARN,              # date fields that could not be parsed (beyond zero dates)
    "silver.cnpj_dv_valid": Severity.WARN,              # CNPJ check digits that do not verify
    "silver.null_rate": Severity.WARN,
    "silver.change_rate": Severity.WARN,                # share of keys that changed this month (anomaly signal)
    "silver.key_churn": Severity.WARN,                  # share of last month's keys absent (key format change?)
    "silver.current_rows_match_source": Severity.BLOCK, # current versions == rows of the month after dedup
    # gold
    "gold.rows_match_silver": Severity.BLOCK,           # fan-out / fan-in guard on joins
    "gold.orphan_rate": Severity.WARN,                  # foreign codes without a match in the dimension
    "gold.rows_nonzero": Severity.BLOCK,
    # maintenance
    "maintenance.vacuum_retention": Severity.WARN,      # never vacuum below the time-travel retention
    # Spark scratch (every Spark task; pipelines/commons/disk_guard.py)
    "spark.scratch_reserve": Severity.BLOCK,            # jobs cancelled: scratch SSD (Postgres, Airflow) filling
    # discovery of scraped sources (ANP portal)
    "discover.catalog_nonempty": Severity.BLOCK,        # the page parsed into at least one known file
    "discover.unclassified_links": Severity.WARN,       # data links the contract does not recognise (scrape drift)
    "discover.weekly_date_found": Severity.WARN,        # "atualizado em" of the weekly files found on the page
    "discover.files_unlisted": Severity.WARN,           # files known before are no longer linked from the page
    "discover.files_changed_at_source": Severity.WARN,  # a downloaded file changed size at the source (republished)
    "discover.period_gaps": Severity.WARN,              # missing months/semesters inside a published series
    # downloads of scraped sources
    "landing.downloads_ok": Severity.BLOCK,             # files were pending and none could be downloaded
    "landing.download_failures": Severity.WARN,         # some files failed (retried on the next run)
    # bronze in Postgres (ANP)
    "bronze.contract_columns": Severity.BLOCK,          # header lacks contract columns (file refused, run fails)
    "bronze.extra_columns": Severity.WARN,              # header has columns outside the contract (dropped)
    "bronze.encoding_fallback": Severity.WARN,          # not valid UTF-8: decoded lossy (bad bytes replaced)
    "bronze.rows_vs_previous_version": Severity.WARN,   # a republished file differs too much from the loaded one
    "bronze.dates_outside_period": Severity.WARN,       # collection dates outside the file's period (misclassified?)
    "bronze.load_failures": Severity.WARN,              # some files failed to load (retried on the next run)
    "bronze.empty_records": Severity.WARN,              # all-blank records (CSV footer) quarantined as empty_record
    "preflight.postgres": Severity.BLOCK,               # data database reachable and its schemas exist
    "preflight.source_reachable": Severity.WARN,        # source page answers (discover fails anyway if not)
    # LC 214 RAG (pipelines/lc214/health.py, ADR 0007): the serving projections are the lake's current version...
    "lc214.serving_content_parity": Severity.BLOCK,     # ai.lc214_dispositivo == silver by hash of (id, row_hash)
    "lc214.serving_single_version": Severity.BLOCK,     # one (law, parser) version served
    "lc214.vector_parity": Severity.BLOCK,              # chunk ids in pgvector == chunks.parquet
    "lc214.vector_same_law": Severity.BLOCK,            # vectors and provisions of one law version, one model
    # ... and the controls themselves ran (a skipped gate must not look green)
    "lc214.retrieval_gate_liveness": Severity.WARN,     # last lc05 verdict <= LC214_GATE_LIVENESS_DAYS
    "lc214.answer_gate_liveness": Severity.WARN,        # last lc06 verdict (or up to date) <= the same
    "lc214.llm_usage_recorded": Severity.WARN,          # every LLM call of the last generation in ai.llm_call
    "lc214.traces_recorded": Severity.WARN,             # every phrasing of the last generation in ai.lc214_trace
    # LC 214 preflight
    "preflight.ollama": Severity.WARN,                  # Ollama answers and has the generation model (else lc06 skips)
    "preflight.embedding_model_cached": Severity.BLOCK, # the embedding model is in the HF cache (tasks run offline)
    "preflight.pgvector": Severity.BLOCK,               # extension vector + the ai schema tables exist
    # NF-e (project 4, ADR 0012): pushed delivery batches -> custody -> bronze
    "preflight.nfe_landing_floor": Severity.BLOCK,      # landing disk below NFE_LANDING_FLOOR_GIB: custody cannot grow
    "nfe.inbox_stalled": Severity.WARN,                 # inbox folder without its control file for too long
    "nfe.delivery_incomplete": Severity.WARN,           # files missing, extra or with another hash than declared
    "nfe.delivery_redelivered": Severity.WARN,          # a claimed batch arrived again (set aside, not reloaded)
    "nfe.delivery_rejected": Severity.BLOCK,            # control file unreadable: that batch only; checked at the end
    "nfe.bronze_rows_match_custody": Severity.BLOCK,    # one bronze row per XML file in custody, per batch
    "nfe.bronze_hash_match": Severity.BLOCK,            # sha256 of bronze content == sha256 checked at custody
    "nfe.bronze_decode_errors": Severity.WARN,          # files that are not UTF-8 (kept with xml NULL)
    "nfe.bronze_unknown_doc_type": Severity.WARN,       # files whose root is neither nfeProc/NFe nor procEventoNFe
    "nfe.silver_rows_match_outcome": Severity.BLOCK,    # one outcome per bronze file; each silver table = its outcomes
    "nfe.silver_key_unique": Severity.BLOCK,            # natural keys once in nota / item / evento (model-breaking)
    "nfe.silver_quarantine": Severity.WARN,             # files refused by the entry rules (kept with the reason)
    "nfe.silver_cross_batch_resend": Severity.WARN,     # a document already kept arrived again in another batch
    "nfe.silver_type_errors": Severity.WARN,            # XML values that did not fit their silver type (NULL)
    "nfe.gate_silver_truth": Severity.BLOCK,            # gate: silver x truth, recall 100 %, 0 false positives
    "nfe.reconcile_counts": Severity.BLOCK,             # custody = bronze = silver + quarantine + resends, re-read
    "nfe.storage_budget": Severity.WARN,                # project storage above 80 % of NFE_STORAGE_BUDGET_GIB (D2)
    # nfe05_ref_sync (milestone 3, ADR 0014): the reference the audit reads
    "nfe.ref_source_counts": Severity.BLOCK,            # ref_rtc rows = what ctrl.rtc_carga recorded at load
    "nfe.ref_key_unique": Severity.BLOCK,               # the source id of every mirrored row is present and unique
    "nfe.ref_version_order": Severity.BLOCK,            # the RTC version is not older than the last one mirrored
    "nfe.ref_parity": Severity.BLOCK,                   # current Delta mirror = ref_rtc (content digest per table)
    "nfe.ref_ncm_prefix": Severity.WARN,                # NCM list codes are 2-8 digits (prefix match of rule B01)
    "nfe.rate_seed_provision": Severity.WARN,           # a current reference rate without its LC 214 provision
    "nfe.rule_set_unbumped": Severity.BLOCK,            # same rule_set_version in the lake with another content
    "nfe.rule_set_unlocked": Severity.WARN,             # rule_set.lock.json does not pin the content of the version
    # NF-e audit engine (milestone 3c, ADR 0013): a fiscal finding is never a pipeline failure; these judge the engine
    "nfe.audit_reference_missing": Severity.BLOCK,      # nfe_ref holds no RTC version: nothing to judge by
    "nfe.audit_rule_set_mismatch": Severity.BLOCK,      # repository rule set != the one nfe05_ref_sync loaded
    "nfe.audit_ref_overlap": Severity.BLOCK,            # two reference rows of one key in force on the same day
    "nfe.audit_coverage_balance": Severity.BLOCK,       # in scope != evaluated + not judged, per rule and month
    "nfe.audit_missing_fields": Severity.WARN,          # items not judged: a field a rule requires is missing
    "nfe.findings_gate": Severity.BLOCK,                # gate: findings x truth, recall 100 %, 0 FP, gaps as catalog
    "nfe.findings_gate_truth_missing": Severity.WARN,   # audited batches without ground truth are not gated
    "nfe.gold_rule_set_unpromoted": Severity.BLOCK,     # a current finding comes from an unpromoted rule set
    "nfe.gold_reconcile": Severity.BLOCK,               # gold != silver / findings, or marts don't add up
    "nfe.gold_delta_recompute": Severity.BLOCK,         # a finding's Δ recomputed from silver != the stored Δ
    "nfe.gold_serving_parity": Severity.BLOCK,          # Postgres serving copy != the Delta marts (rolled back)
    "nfe.gold_batch_unaudited": Severity.WARN,          # batch not audited at its current silver run: left out
    "nfe.gold_orphan_findings": Severity.WARN,          # current finding whose item is not in audited silver: left out
    # NF-e bounded agent gate (milestone 5, ADR 0015 §8): the golden set through agent.answer(), LLM off and on
    "nfe.agent_slots": Severity.BLOCK,                  # a golden slot the gold cannot fill (a failed case, no skip)
    "nfe.agent_routing": Severity.BLOCK,                # intent / resolved params / reason differ from the golden set
    "nfe.agent_outcome": Severity.BLOCK,                # outcome or seal differ from the golden set
    "nfe.agent_unsourced": Severity.BLOCK,              # a final text with a number, citation or rule not in its facts
    "nfe.agent_fact_pack_stable": Severity.BLOCK,       # the same request and gold gave another fact pack sha
    "nfe.agent_llm_acceptance": Severity.BLOCK,         # LLM narratives accepted < baseline - tolerance (per model)
    "nfe.agent_baseline_missing": Severity.WARN,        # no acceptance baseline for this model + prompt version
    "nfe.agent_llm_unavailable": Severity.WARN,         # Ollama down / kill switch: only the template pass gated
}


class BlockingCheckFailed(Exception):
    """A BLOCK check failed: the task must stop."""

    def __init__(self, check_name: str, message: str):
        super().__init__(f"{check_name}: {message}")
        self.check_name = check_name


def severity_of(check_name: str) -> Severity:
    try:
        return SEVERITY[check_name]
    except KeyError:
        raise KeyError(f"check '{check_name}' is not registered in pipelines/commons/dq.py SEVERITY") from None
