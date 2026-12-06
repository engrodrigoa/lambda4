"""NF-e fiscal findings model (milestone 3c, ADR 0013): tables, views, rule metadata and the pure helpers of the audit
engine (scope, supersede reason, authorizer gap). Spark code lives in `audit_rules.py` (evaluation) and
`nfe06_audit.py` (scope, MERGE, coverage); this module only holds names, DDL and plain Python.

Tables (database `nfe_findings`, `s3://gold/nfe_findings/`, ADR 0012 §2):

    finding         one failed rule on one item (or note, E01/E02) under one set of versions; insert-only MERGE on
                    `finding_id`, supersede columns set in the same MERGE (ADR 0013 §1, §4). Partition `_issue_month`.
    rule_coverage   audit run x rule x issue month: in scope, evaluated, not judged (with reasons), failed. Passes are
                    counted here, never stored per item (ADR 0013 §1).
    audit_batch     one row per audit run (scope x run): what was judged, with which versions, what changed. Written
                    last: a run is complete when its row is there.

A finding is current when `superseded_at IS NULL`; cleared on re-audit = `superseded_at` set and `superseded_by` NULL;
replaced = `superseded_by` points to the new finding (views `finding_current`, `finding_history`).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from typing import Any

FINDINGS_DATABASE = "nfe_findings"
FINDING_TABLE = f"{FINDINGS_DATABASE}.finding"
COVERAGE_TABLE = f"{FINDINGS_DATABASE}.rule_coverage"
AUDIT_BATCH_TABLE = f"{FINDINGS_DATABASE}.audit_batch"
CURRENT_VIEW = f"{FINDINGS_DATABASE}.finding_current"
HISTORY_VIEW = f"{FINDINGS_DATABASE}.finding_history"

STATUSES = ("pass", "fail", "not_judged")
NOTE_RULES = ("E01", "E02")                      # judged per note: n_item NULL
ENGINE_LEVELS = ("L0", "L1")                     # S01 (L2) is the classifier of milestone 7, not this engine
SUPERSEDE_REASONS = ("rtc_version", "rule_version", "silver_reload")
SCOPE_KINDS = ("batch", "silver_reload", "rtc_version", "rule_set", "full")

FINDING_COLUMNS: list[tuple[str, str]] = [
    # identity
    ("finding_id", "string"), ("chave_acesso", "string"), ("n_item", "int"), ("_issue_month", "int"),
    ("dh_emissao", "timestamp"), ("dt_emissao", "date"), ("modelo", "string"), ("emit_cnpj", "string"),
    ("emit_uf", "string"), ("dest_uf", "string"), ("cclasstrib", "string"), ("cst_ibscbs", "string"),
    ("ncm", "string"), ("cfop", "string"),
    # rule
    ("rule_id", "string"), ("rule_version", "int"), ("rule_set_version", "string"), ("level", "string"),
    ("family", "string"), ("grade", "string"), ("interpretation", "string"),
    # authorizer
    ("nt_rule", "string"), ("authorizer_gap", "boolean"),
    # evidence
    ("declared", "map<string,string>"), ("expected", "map<string,string>"), ("evidence", "string"),
    # delta (expected - declared, positive = under-declared)
    ("delta_cbs", "decimal(15,2)"), ("delta_ibs_uf", "decimal(15,2)"), ("delta_ibs_mun", "decimal(15,2)"),
    ("delta_total", "decimal(15,2)"), ("delta_informational", "boolean"),
    # versions (P4)
    ("rtc_sha", "string"), ("rtc_seq", "bigint"), ("law_version", "string"), ("nt_version", "string"),
    # lineage
    ("_batch_id", "string"), ("_file_sha256", "string"), ("audit_run_id", "string"), ("scope_id", "string"),
    ("found_at", "timestamp"),
    # supersede (P7)
    ("superseded_by", "string"), ("superseded_at", "timestamp"), ("supersede_reason", "string"),
    ("content_changed", "boolean"),
]
SUPERSEDE_COLUMNS = ("superseded_by", "superseded_at", "supersede_reason", "content_changed")

COVERAGE_COLUMNS: list[tuple[str, str]] = [
    ("audit_run_id", "string"), ("scope_id", "string"), ("rule_id", "string"), ("rule_version", "int"),
    ("rule_set_version", "string"), ("unit", "string"), ("_issue_month", "int"), ("in_scope", "bigint"),
    ("evaluated", "bigint"), ("passed", "bigint"), ("failed", "bigint"), ("not_judged", "bigint"),
    ("not_judged_reasons", "map<string,bigint>"), ("rtc_seq", "bigint"), ("recorded_at", "timestamp"),
]

AUDIT_BATCH_COLUMNS: list[tuple[str, str]] = [
    ("scope_id", "string"), ("audit_run_id", "string"), ("scope_kinds", "array<string>"),
    ("batch_ids", "array<string>"), ("silver_runs", "map<string,string>"), ("rtc_seq", "bigint"),
    ("rtc_sha", "string"), ("prev_rtc_seq", "bigint"), ("rule_set_version", "string"), ("rule_set_sha", "string"),
    ("issue_months", "array<int>"), ("items_in_scope", "bigint"), ("notes_in_scope", "bigint"),
    ("evaluations", "bigint"), ("findings_in_run", "bigint"), ("findings_new", "bigint"),
    ("findings_replaced", "bigint"), ("findings_cleared", "bigint"), ("authorizer_gaps", "bigint"),
    ("started_at", "timestamp"), ("finished_at", "timestamp"), ("_run_id", "string"),
]

TABLE_PROPERTIES = {
    # setting superseded_* writes only the rows it touches (ADR 0011, ADR 0013 §7); CDF for diagnosis (ADR 0012 §5)
    "delta.enableDeletionVectors": "true",
    "delta.enableChangeDataFeed": "true",
    "delta.autoOptimize.optimizeWrite": "true",
}


def ddl(columns: list[tuple[str, str]]) -> str:
    return ", ".join(f"`{n}` {t}" for n, t in columns)


def create_table_sql(table: str, columns: list[tuple[str, str]], location: str, comment: str,
                     partition: str | None = None, properties: dict[str, str] | None = None) -> str:
    part = f" PARTITIONED BY ({partition})" if partition else ""
    props = ""
    if properties:
        props = " TBLPROPERTIES (" + ", ".join(f"'{k}' = '{v}'" for k, v in properties.items()) + ")"
    return (f"CREATE TABLE IF NOT EXISTS {table} ({ddl(columns)}) USING DELTA{part} LOCATION '{location}' "
            f"COMMENT '{comment}'{props}")


def views_sql() -> list[str]:
    cols = ", ".join(n for n, _ in FINDING_COLUMNS)
    return [
        f"""CREATE OR REPLACE VIEW {CURRENT_VIEW}
            COMMENT 'current fiscal findings (superseded_at IS NULL), ADR 0013 §2'
            AS SELECT {cols} FROM {FINDING_TABLE} WHERE superseded_at IS NULL""",
        f"""CREATE OR REPLACE VIEW {HISTORY_VIEW}
            COMMENT 'every finding with its state: current, replaced (superseded_by) or cleared (passes now)'
            AS SELECT {cols},
                      CASE WHEN superseded_at IS NULL THEN 'current'
                           WHEN superseded_by IS NULL THEN 'cleared' ELSE 'replaced' END AS state
               FROM {FINDING_TABLE}""",
    ]


# ------------------------------------------------------------------------------------------------- rule metadata
def engine_params(rule_set: dict[str, Any]) -> dict[str, Any]:
    eng = rule_set["catalog"].get("engine") or {}
    missing = {"classification_taxes", "tax_of_sigla", "model_dfe", "amount_tolerance", "rate_tolerance",
               "classification_gate", "depends_on_classification"} - set(eng)
    if missing:
        raise ValueError(f"catalog engine block lacks {sorted(missing)}")
    return eng


def engine_rules(rule_set: dict[str, Any]) -> list[dict[str, Any]]:
    """The deterministic rules the engine judges (L0/L1, not retired)."""
    return [r for r in rule_set["catalog"]["rules"]
            if r["level"] in ENGINE_LEVELS and r["interpretation"] != "retired"]


def gap_since(rule: dict[str, Any]) -> dt.date | None:
    """First day an authorizer rejection with relation `same` applies to this rule (ADR 0013 §3), or None."""
    dates = [ref["since"] for ref in rule.get("nt_refs") or [] if ref["relation"] == "same" and ref.get("since")]
    if not dates:
        return None
    return min(d if isinstance(d, dt.date) else dt.date.fromisoformat(str(d)) for d in dates)


def authorizer_gap(rule: dict[str, Any], issue_date: dt.date, model: str | None) -> bool:
    """Pure twin of the engine's column (the gate derives the expected flag with it)."""
    since = gap_since(rule)
    return since is not None and issue_date >= since and model == "55"


def rule_meta_rows(rule_set: dict[str, Any]) -> list[dict[str, Any]]:
    cat = rule_set["catalog"]
    law = (cat.get("law") or {}).get("law_version")
    out = []
    for r in engine_rules(rule_set):
        same = [ref for ref in r.get("nt_refs") or [] if ref["relation"] == "same"]
        cites_law = any(str(g).startswith("lc214:") for g in r.get("grounds") or [])
        out.append({
            "rule_id": r["id"], "rule_version": int(r["version"]), "rule_set_version": str(cat["rule_set_version"]),
            "level": r["level"], "family": r["family"], "grade": r["grade"], "interpretation": r["interpretation"],
            "nt_rule": ",".join(ref["rule"] for ref in same) or None, "gap_since": gap_since(r),
            "law_version": law if cites_law else None,
            "nt_version": ",".join(sorted({str(ref["read_in"]) for ref in r.get("nt_refs") or []})) or None,
            "has_delta": bool(r["delta"]),
        })
    return out


RULE_META_DDL = ("rule_id string, rule_version int, rule_set_version string, level string, family string, "
                 "grade string, interpretation string, nt_rule string, gap_since date, law_version string, "
                 "nt_version string, has_delta boolean")


# ------------------------------------------------------------------------------------------------- scope
def scope_id(definition: dict[str, Any]) -> str:
    blob = json.dumps(definition, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def plan_scope(*, auditable: dict[str, str], audited: dict[str, str], last_rtc_seq: int | None, rtc_seq: int,
               last_rule_set: str | None, rule_set_version: str, full: bool = False) -> dict[str, Any]:
    """What one audit run judges (ADR 0013 §4), decided from state, not from the trigger.

    auditable      batch_id -> silver `_run_id` of every RECONCILED batch in silver
    audited        batch_id -> silver `_run_id` the last audit of that batch read
    last_rtc_seq   highest `_rtc_seq` any audit used (None: never audited)
    last_rule_set  rule set version of the last audit (None: never audited)

    Returns kinds (subset of SCOPE_KINDS), `batches` judged whole, and `rtc_since`: when set, the items of the
    already-audited batches touched by reference rows changed in (rtc_since, rtc_seq] are judged too.
    """
    new = sorted(b for b in auditable if b not in audited)
    reloaded = sorted(b for b in auditable if b in audited and audited[b] != auditable[b])
    kinds: list[str] = []
    if full or (last_rule_set is not None and last_rule_set != rule_set_version):
        kinds = ["full" if full else "rule_set"]
        return {"kinds": kinds, "batches": sorted(auditable), "rtc_since": None}
    if new:
        kinds.append("batch")
    if reloaded:
        kinds.append("silver_reload")
    rtc_since = None
    if last_rtc_seq is not None and rtc_seq > last_rtc_seq and any(b in audited for b in auditable):
        kinds.append("rtc_version")
        rtc_since = last_rtc_seq
    return {"kinds": kinds, "batches": new + reloaded, "rtc_since": rtc_since}


def supersede_reason(old: dict[str, Any], *, rtc_seq: int, rule_set_version: str, rule_version: int | None) -> str:
    """Why an old current finding is superseded by this run (pure twin of the MERGE source column)."""
    if old["rtc_seq"] != rtc_seq:
        return "rtc_version"
    rule_changed = rule_version is not None and old["rule_version"] != rule_version
    if old["rule_set_version"] != rule_set_version or rule_changed:
        return "rule_version"
    return "silver_reload"


def finding_id(chave: str, n_item: int | None, rule_id: str, rule_version: int, rule_set_version: str, rtc_sha: str,
               declared_json: str, expected_json: str) -> str:
    """Pure twin of the engine's `finding_id` column: sha256 over the identity, the versions and the content."""
    parts = [chave, "" if n_item is None else str(n_item), rule_id, str(rule_version), rule_set_version, rtc_sha,
             declared_json, expected_json]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
