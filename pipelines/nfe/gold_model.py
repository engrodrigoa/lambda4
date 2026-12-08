"""NF-e gold (milestone 4): risk marts over the current findings of promoted rule sets, the audit-batch index and the
serving copy the conformity board reads. Names, DDL and the pure helpers; Spark code lives in `nfe07_gold.py`, the
independent recomputation of the Δ in `gold_recompute.py`.

Tables (database `nfe_gold`, `s3://gold/nfe/`, ADR 0012 §2, rebuilt per affected issue month with `replaceWhere`):

    item_audit         every item of the audited batches: declared tax, its current findings (counts by grade, rules)
                       and the Δ of its lead finding. Partition `_issue_month`.
    note_audit         every note: items, items with findings, note rules (E01/E02), Δ of the items and of the
                       note totals (E01). Partition `_issue_month`.
    risk_issuer_month  issuer x month, authorized notes only: items, findings, Δ, tax at stake, conformity, rank.
    risk_rule_month    rule x month: findings, the rule's own Δ (overlaps other rules on the same item) and the lead
                       share (adds up to the issuer and code marts).
    risk_code_month    cClassTrib x CST x month, authorized notes only.
    audit_batch_index  one row per delivery batch: reconciled, audited, rule set promoted, gold reconciled ->
                       `conferido` (the report's seal prerequisites, design 0003 §3.3) and why not. Overwritten.
    gold_build         one row per gold run (written last): months, audit runs consumed, checks.

**Why a lead finding.** Each rule recomputes the item's tax correcting one parameter (ADR 0013 §5), so two findings
on one item may describe the same missing tax: adding them counts it twice. The item's Δ is the Δ of its lead
finding: the one with the largest |delta_total| among its findings with a per-tax Δ, ties by rule id. D03 (a sum
field, Δ in `delta_total` only) and the note rules never lead an item; E01 has its own note-level Δ.

**Tax at stake** = the positive part of the item's Δ on an authorized note (positive = under-declared, ADR 0013 §5).
A cancelled note keeps its findings in `item_audit` / `note_audit` (the engine judged it) but owes no tax: it leaves
the risk marts.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any

GOLD_DATABASE = "nfe_gold"
ITEM_AUDIT_TABLE = f"{GOLD_DATABASE}.item_audit"
NOTE_AUDIT_TABLE = f"{GOLD_DATABASE}.note_audit"
RISK_ISSUER_TABLE = f"{GOLD_DATABASE}.risk_issuer_month"
RISK_RULE_TABLE = f"{GOLD_DATABASE}.risk_rule_month"
RISK_CODE_TABLE = f"{GOLD_DATABASE}.risk_code_month"
BATCH_INDEX_TABLE = f"{GOLD_DATABASE}.audit_batch_index"
GOLD_BUILD_TABLE = f"{GOLD_DATABASE}.gold_build"

GRADES = ("critical", "major", "minor", "review")          # design 0002 §2.4, most severe first
TAXES = ("cbs", "ibs_uf", "ibs_mun")
NO_LEAD_RULES = ("D03", "E01", "E02")                       # never the item's lead (see the module docstring)

M = "decimal(15,2)"
DELTA_COLS = [("delta_cbs", M), ("delta_ibs_uf", M), ("delta_ibs_mun", M), ("delta_total", M)]
STAMP_COLS = [("_gold_run_id", "string"), ("built_at", "timestamp")]

ITEM_AUDIT_COLUMNS: list[tuple[str, str]] = [
    ("chave_acesso", "string"), ("n_item", "int"), ("_issue_month", "int"), ("dt_emissao", "date"),
    ("modelo", "string"), ("emit_cnpj", "string"), ("emit_uf", "string"), ("dest_uf", "string"),
    ("fin_nfe", "string"), ("cfop", "string"), ("ncm", "string"), ("cclasstrib", "string"),
    ("cst_ibscbs", "string"), ("_batch_id", "string"), ("cancelled", "boolean"),
    ("vprod", M), ("vbc_ibscbs", M), ("v_cbs", M), ("v_ibs_uf", M), ("v_ibs_mun", M), ("v_tax", M),
    ("findings", "int"), ("findings_critical", "int"), ("findings_major", "int"), ("findings_minor", "int"),
    ("gap_findings", "int"), ("worst_grade", "string"), ("rules", "array<string>"),
    ("lead_finding_id", "string"), ("lead_rule", "string"), *DELTA_COLS, ("at_stake", M),
    ("delta_informational", "boolean"), ("rule_set_version", "string"), ("rtc_seq", "bigint"), *STAMP_COLS,
]

NOTE_AUDIT_COLUMNS: list[tuple[str, str]] = [
    ("chave_acesso", "string"), ("_issue_month", "int"), ("dt_emissao", "date"), ("modelo", "string"),
    ("emit_cnpj", "string"), ("emit_uf", "string"), ("dest_uf", "string"), ("fin_nfe", "string"),
    ("_batch_id", "string"), ("cancelled", "boolean"), ("items", "int"), ("items_with_findings", "int"),
    ("findings", "int"), ("note_findings", "int"), ("gap_findings", "int"), ("worst_grade", "string"),
    ("note_rules", "array<string>"), ("v_nf", M), ("v_cbs", M), ("v_ibs_uf", M), ("v_ibs_mun", M),
    ("delta_items_total", M), ("at_stake", M),
    ("delta_note_cbs", M), ("delta_note_ibs_uf", M), ("delta_note_ibs_mun", M), ("delta_note_total", M),
    *STAMP_COLS,
]

_RISK_MEASURES: list[tuple[str, str]] = [
    ("items", "bigint"), ("items_with_findings", "bigint"), ("findings", "bigint"), ("findings_critical", "bigint"),
    ("findings_major", "bigint"), ("findings_minor", "bigint"), ("gap_findings", "bigint"), ("v_tax", M),
    *DELTA_COLS, ("at_stake", M), ("delta_informational", "boolean"),
]

RISK_ISSUER_COLUMNS: list[tuple[str, str]] = [
    ("_issue_month", "int"), ("emit_cnpj", "string"), ("emit_uf", "string"), ("notes", "bigint"),
    ("notes_with_findings", "bigint"), *_RISK_MEASURES, ("conformity_pct", "decimal(7,2)"),
    ("rank_at_stake", "int"), *STAMP_COLS,
]

RISK_CODE_COLUMNS: list[tuple[str, str]] = [
    ("_issue_month", "int"), ("cclasstrib", "string"), ("cst_ibscbs", "string"), *_RISK_MEASURES,
    ("conformity_pct", "decimal(7,2)"), *STAMP_COLS,
]

RISK_RULE_COLUMNS: list[tuple[str, str]] = [
    ("_issue_month", "int"), ("rule_id", "string"), ("family", "string"), ("level", "string"), ("grade", "string"),
    ("unit", "string"), ("findings", "bigint"), ("gap_findings", "bigint"), *DELTA_COLS,
    ("lead_findings", "bigint"), ("lead_delta_total", M), ("lead_at_stake", M), ("delta_informational", "boolean"),
    *STAMP_COLS,
]

BATCH_INDEX_COLUMNS: list[tuple[str, str]] = [
    ("_batch_id", "string"), ("issue_months", "array<int>"), ("notes", "bigint"), ("notes_cancelled", "bigint"),
    ("items", "bigint"), ("silver_run_id", "string"), ("reconciled", "boolean"), ("audited", "boolean"),
    ("last_audit_run_id", "string"), ("last_audited_at", "timestamp"), ("rule_set_version", "string"),
    ("rule_set_promoted", "boolean"), ("rtc_seq", "bigint"), ("rtc_sha", "string"), ("findings", "bigint"),
    ("items_with_findings", "bigint"), ("findings_critical", "bigint"), ("gap_findings", "bigint"),
    ("delta_total", M), ("at_stake", M), ("gold_reconciled", "boolean"), ("conferido", "boolean"),
    ("not_conferido", "array<string>"), *STAMP_COLS,
]

GOLD_BUILD_COLUMNS: list[tuple[str, str]] = [
    ("_gold_run_id", "string"), ("full_build", "boolean"), ("months", "array<int>"), ("audit_run_ids", "array<string>"),
    ("batches", "int"), ("items", "bigint"), ("notes", "bigint"), ("findings", "bigint"),
    ("recomputed", "bigint"), ("recompute_mismatches", "bigint"), ("reconciled", "boolean"),
    ("rule_set_version", "string"), ("rtc_seq", "bigint"), ("max_issue_date", "date"),
    ("serving_rows", "map<string,bigint>"), ("started_at", "timestamp"), ("finished_at", "timestamp"),
]

TABLES: dict[str, tuple[list[tuple[str, str]], str | None, str]] = {
    ITEM_AUDIT_TABLE: (ITEM_AUDIT_COLUMNS, "_issue_month",
                       "every audited item: declared tax, current findings and the Δ of its lead finding"),
    NOTE_AUDIT_TABLE: (NOTE_AUDIT_COLUMNS, "_issue_month",
                       "every audited note: items with findings, note rules, Δ of the items and of the totals"),
    RISK_ISSUER_TABLE: (RISK_ISSUER_COLUMNS, None, "issuer x issue month risk, authorized notes"),
    RISK_RULE_TABLE: (RISK_RULE_COLUMNS, None, "rule x issue month: findings, own and lead delta"),
    RISK_CODE_TABLE: (RISK_CODE_COLUMNS, None, "cClassTrib x CST x issue month risk, authorized notes"),
    BATCH_INDEX_TABLE: (BATCH_INDEX_COLUMNS, None, "one row per delivery batch: seal prerequisites"),
    GOLD_BUILD_TABLE: (GOLD_BUILD_COLUMNS, None, "one row per gold build (written last)"),
}
MONTH_TABLES = (ITEM_AUDIT_TABLE, NOTE_AUDIT_TABLE, RISK_ISSUER_TABLE, RISK_RULE_TABLE, RISK_CODE_TABLE)

TABLE_PROPERTIES = {"delta.autoOptimize.optimizeWrite": "true"}

# ------------------------------------------------------------------------------------------------- serving (Postgres)
# Grafana reads Postgres only; the board's numbers are these copies of the gold (design 0003 §3.3 lane 5), written in
# one transaction per build and checked against the Delta marts before the commit.
SERVING_SCHEMA = "nfe_gold"
SERVING_TABLES: dict[str, str] = {
    RISK_ISSUER_TABLE: f"{SERVING_SCHEMA}.risk_issuer_month",
    RISK_RULE_TABLE: f"{SERVING_SCHEMA}.risk_rule_month",
    RISK_CODE_TABLE: f"{SERVING_SCHEMA}.risk_code_month",
    BATCH_INDEX_TABLE: f"{SERVING_SCHEMA}.audit_batch_index",
    ITEM_AUDIT_TABLE: f"{SERVING_SCHEMA}.item_flagged",           # items with at least one finding
    GOLD_BUILD_TABLE: f"{SERVING_SCHEMA}.gold_build",
}
ITEM_FLAGGED_COLUMNS = ("chave_acesso", "n_item", "_issue_month", "dt_emissao", "emit_cnpj", "emit_uf", "cfop",
                        "ncm", "cclasstrib", "cst_ibscbs", "_batch_id", "cancelled", "v_tax", "findings",
                        "worst_grade", "rules", "gap_findings", "lead_rule", "lead_finding_id", "delta_cbs",
                        "delta_ibs_uf", "delta_ibs_mun", "delta_total", "at_stake", "delta_informational",
                        "rule_set_version", "rtc_seq", "_gold_run_id", "built_at")

PG_TYPES = {"string": "text", "int": "integer", "bigint": "bigint", "date": "date", "timestamp": "timestamptz",
            "boolean": "boolean", M: "numeric(15,2)", "decimal(7,2)": "numeric(7,2)", "array<string>": "text",
            "array<int>": "text", "map<string,bigint>": "jsonb"}


def serving_columns(table: str) -> list[tuple[str, str]]:
    cols = TABLES[table][0]
    if table == ITEM_AUDIT_TABLE:
        keep = set(ITEM_FLAGGED_COLUMNS)
        cols = [c for c in cols if c[0] in keep]
    return cols


def serving_ddl() -> list[str]:
    """Idempotent DDL of the serving schema (values from code). Arrays travel as comma-joined text, maps as jsonb."""
    out = [f"CREATE SCHEMA IF NOT EXISTS {SERVING_SCHEMA}",
           f"COMMENT ON SCHEMA {SERVING_SCHEMA} IS 'NF-e auditor gold, serving copy of the Delta marts for Grafana "
           f"and DBeaver (written by pipelines.nfe.nfe07_gold, milestone 4)'"]
    for table, pg in SERVING_TABLES.items():
        cols = ", ".join(f"{n} {PG_TYPES[t]}" for n, t in serving_columns(table))
        out.append(f"CREATE TABLE IF NOT EXISTS {pg} ({cols})")
    out.append(f"CREATE INDEX IF NOT EXISTS item_flagged_month ON {SERVING_TABLES[ITEM_AUDIT_TABLE]} (_issue_month)")
    out.append(f"""DO $$ DECLARE r text; BEGIN
        FOREACH r IN ARRAY ARRAY['grafana_ro', 'dbeaver_ro'] LOOP
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
                EXECUTE format('GRANT USAGE ON SCHEMA {SERVING_SCHEMA} TO %I', r);
                EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA {SERVING_SCHEMA} TO %I', r);
            END IF;
        END LOOP; END $$""")
    return out


# ------------------------------------------------------------------------------------------------- pure helpers
def ddl(columns: list[tuple[str, str]]) -> str:
    return ", ".join(f"`{n}` {t}" for n, t in columns)


def grade_rank(grade: str | None) -> int:
    """0 = most severe; unknown grades sort last."""
    return GRADES.index(grade) if grade in GRADES else len(GRADES)


def worst_grade(grades: list[str | None]) -> str | None:
    known = [g for g in grades if g]
    return min(known, key=grade_rank) if known else None


def lead_finding(findings: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The item's lead finding (module docstring): largest |delta_total| among findings with a per-tax Δ, ties by
    rule id then finding id. Pure twin of the Spark window in nfe07 (tests compare both)."""
    cand = [f for f in findings if f["rule_id"] not in NO_LEAD_RULES
            and any(f.get(f"delta_{t}") is not None for t in TAXES) and f.get("delta_total") is not None]
    if not cand:
        return None
    return min(cand, key=lambda f: (-abs(Decimal(str(f["delta_total"]))), f["rule_id"], f["finding_id"]))


def at_stake(delta_total: Any, cancelled: bool) -> Decimal:
    if cancelled or delta_total is None:
        return Decimal("0.00")
    d = Decimal(str(delta_total))
    return d if d > 0 else Decimal("0.00")


def pending_runs(audit_runs: list[dict[str, Any]], consumed: set[str]) -> list[dict[str, Any]]:
    """Audit runs (`audit_batch` rows) the gold has not read yet, oldest first."""
    return sorted((r for r in audit_runs if r["audit_run_id"] not in consumed), key=lambda r: r["finished_at"])


def conferido(*, reconciled: bool, audited: bool, promoted: bool, gold_reconciled: bool) -> tuple[bool, list[str]]:
    """The batch-level prerequisites of the report's seal (design 0003 §3.3 lane 5); the numbers check of the text is
    the agent's (milestone 5). Returns (sealed, reasons it is not)."""
    reasons = [name for name, ok in (("not_reconciled", reconciled), ("not_audited", audited),
                                     ("rule_set_not_promoted", promoted), ("gold_not_reconciled", gold_reconciled))
               if not ok]
    return not reasons, reasons


def month_predicate(months: list[int]) -> str:
    if not months:
        raise ValueError("no months")
    return "_issue_month IN (" + ", ".join(str(int(m)) for m in sorted(set(months))) + ")"
