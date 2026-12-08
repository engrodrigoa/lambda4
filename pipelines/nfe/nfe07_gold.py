"""nfe07 - gold: risk marts over the current findings of promoted rule sets, the audit-batch index and the serving copy
the conformity board reads (milestone 4, design 0003 §3.2 / §3.3, ADR 0012 §2, ADR 0013 §6).

    python -m pipelines.nfe.nfe07_gold
    python -m pipelines.nfe.nfe07_gold --full             # every month of every audited batch again

**Scope from state.** The gold reads the audit runs (`nfe_findings.audit_batch`) no gold build has consumed yet and
rebuilds their issue months, plus the issue months of notes cancelled by events of those runs' batches (a late
cancellation changes a past month). No gold yet, or `--full`: every month. Nothing pending -> exit 99.

**What it reads.** Silver items and notes of the batches audited at their current silver run (a batch reloaded and not
yet re-audited is left out: WARN `nfe.gold_batch_unaudited`), note status (cancelled), and the current findings. Every
current finding of the months must come from a promoted rule set (BLOCK `nfe.gold_rule_set_unpromoted`, ADR 0013
§6): a candidate that failed its gate never reaches the gold, which keeps its last good build. A current finding whose
item is no longer in silver is an orphan: left out, WARN `nfe.gold_orphan_findings`.

**Checks before anything is written** (BLOCK):
  * `nfe.gold_reconcile`: per month, gold items/notes = silver, declared tax = silver, findings in the gold = current
    findings, and the marts add up to `item_audit` (issuer, code and the rule mart's lead share);
  * `nfe.gold_delta_recompute`: every finding's Δ recomputed from silver by `gold_recompute` (independent of the
    engine) equals the stored Δ, and the recomputed lead Δ per month equals the gold's.

Writes, in order: the month marts (`replaceWhere` on the months), `audit_batch_index` (overwrite), the Postgres serving
copy (one transaction, parity BLOCK `nfe.gold_serving_parity` before the commit), `gold_build` (last: a build is
complete when its row is there).
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import spark_session
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe import audit_model as A
from pipelines.nfe import gold_model as G
from pipelines.nfe import gold_recompute as GR
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE
from pipelines.nfe.nfe06_audit import auditable_batches, audited_state

TASK_ID = "nfe07_gold"
SPARK_CONF = {"spark.sql.shuffle.partitions": "8", "spark.sql.parquet.compression.codec": "zstd"}
KEY = ["chave_acesso", "n_item"]
TAXES = G.TAXES
ITEM_SILVER = ["chave_acesso", "n_item", "_issue_month", "cfop", "ncm", "cclasstrib", "cst_ibscbs", "_batch_id",
               "vprod", "vbc_ibscbs", "v_cbs", "v_ibs_uf", "v_ibs_mun"]
NOTE_SILVER = ["chave_acesso", "_issue_month", "dt_emissao", "modelo", "emit_cnpj", "emit_uf", "dest_uf", "fin_nfe",
               "_batch_id", "v_nf", "v_cbs", "v_ibs_uf", "v_ibs_mun", "v_ibs"]


# ------------------------------------------------------------------------------------------------- tables
def location(table: str) -> str:
    s = get_settings()
    return s.lake_uri(s.bucket_gold, "nfe", table.split(".", 1)[1])


def ensure_gold(spark) -> None:
    s = get_settings()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {G.GOLD_DATABASE} COMMENT 'NF-e auditor gold: risk marts and the "
              f"audit-batch index (milestone 4)' LOCATION '{s.lake_uri(s.bucket_gold, 'nfe')}/'")
    for table, (cols, part, comment) in G.TABLES.items():
        spark.sql(A.create_table_sql(table, cols, location(table), comment, partition=part,
                                     properties=G.TABLE_PROPERTIES))


# ------------------------------------------------------------------------------------------------- state
def consumed_runs(spark) -> set[str]:
    if not spark.catalog.tableExists(G.GOLD_BUILD_TABLE):
        return set()
    return {r["a"] for r in spark.sql(f"SELECT explode(audit_run_ids) AS a FROM {G.GOLD_BUILD_TABLE}").collect()}


def audit_runs(spark) -> list[dict[str, Any]]:
    if not spark.catalog.tableExists(A.AUDIT_BATCH_TABLE):
        return []
    cols = ("audit_run_id", "issue_months", "batch_ids", "silver_runs", "rule_set_version", "rtc_seq", "rtc_sha",
            "finished_at")
    return [r.asDict() for r in spark.table(A.AUDIT_BATCH_TABLE).select(*cols).collect()]


def cancelled_months(spark, batches: list[str]) -> set[int]:
    """Issue months of notes cancelled by events delivered in `batches` (a late cancellation reopens a past month)."""
    from pyspark.sql import functions as F

    if not batches or not spark.catalog.tableExists(M.EVENTO_TABLE):
        return set()
    ev = (spark.table(M.EVENTO_TABLE).where((F.col("tp_evento") == M.CANCEL_EVENT) & F.col("_batch_id").isin(batches))
          .select("chave_acesso").distinct())
    rows = spark.table(M.NOTA_TABLE).join(ev, "chave_acesso", "left_semi").select("_issue_month").distinct().collect()
    return {int(r["_issue_month"]) for r in rows}


def promoted_versions(spark) -> set[str]:
    if not spark.catalog.tableExists(R.RULE_SET_TABLE):
        return set()
    return {r["rule_set_version"] for r in spark.table(R.RULE_SET_TABLE).where("promoted").collect()}


# ------------------------------------------------------------------------------------------------- build
def _grade_rank(col):
    from pyspark.sql import functions as F

    out = F.lit(len(G.GRADES))
    for i, g in reversed(list(enumerate(G.GRADES))):
        out = F.when(col == g, F.lit(i)).otherwise(out)
    return out


def _grade_of(rank):
    from pyspark.sql import functions as F

    out = F.lit(None).cast("string")
    for i, g in reversed(list(enumerate(G.GRADES))):
        out = F.when(rank == i, F.lit(g)).otherwise(out)
    return out


def _z(c):
    from pyspark.sql import functions as F

    return F.coalesce(c, F.lit(0))


def _m(c):
    return c.cast(G.M)


def build_frames(spark, items, notes, findings, *, rule_set_version: str, rtc_seq: int, run_id: str,
                 built: datetime) -> dict[str, Any]:
    """The five month marts from silver items/notes (with `cancelled`) and the current item/note findings."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    stamp = [F.lit(run_id).alias("_gold_run_id"), F.lit(built).cast("timestamp").alias("built_at")]
    f_item = findings.where(F.col("n_item").isNotNull())
    f_note = findings.where(F.col("n_item").isNull())
    has_tax_delta = F.lit(False)
    for t in TAXES:
        has_tax_delta = has_tax_delta | F.col(f"delta_{t}").isNotNull()
    w = Window.partitionBy(*KEY).orderBy(F.desc(F.abs("delta_total")), "rule_id", "finding_id")
    lead = (f_item.where(~F.col("rule_id").isin(*G.NO_LEAD_RULES) & has_tax_delta & F.col("delta_total").isNotNull())
            .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select(*KEY, F.col("finding_id").alias("lead_finding_id"), F.col("rule_id").alias("lead_rule"),
                    *[F.col(f"delta_{t}") for t in (*TAXES, "total")], "delta_informational"))
    agg = f_item.groupBy(*KEY).agg(
        F.count(F.lit(1)).cast("int").alias("findings"),
        *[F.sum(F.when(F.col("grade") == g, 1).otherwise(0)).cast("int").alias(f"findings_{g}")
          for g in ("critical", "major", "minor")],
        F.sum(F.when(F.col("authorizer_gap"), 1).otherwise(0)).cast("int").alias("gap_findings"),
        F.min(_grade_rank(F.col("grade"))).alias("_rank"),
        F.array_sort(F.collect_set("rule_id")).alias("rules"))

    v_tax = _m(_z(F.col("v_cbs")) + _z(F.col("v_ibs_uf")) + _z(F.col("v_ibs_mun")))
    item_audit = (items.join(agg, KEY, "left").join(lead, KEY, "left")
                  .select(*[F.col(c) for c in ("chave_acesso", "n_item", "_issue_month", "dt_emissao", "modelo",
                                                "emit_cnpj", "emit_uf", "dest_uf", "fin_nfe", "cfop", "ncm",
                                                "cclasstrib", "cst_ibscbs", "_batch_id", "cancelled")],
                          *[_m(F.col(c)).alias(c) for c in ("vprod", "vbc_ibscbs", "v_cbs", "v_ibs_uf", "v_ibs_mun")],
                          v_tax.alias("v_tax"),
                          *[_z(F.col(c)).cast("int").alias(c) for c in
                            ("findings", "findings_critical", "findings_major", "findings_minor", "gap_findings")],
                          _grade_of(F.col("_rank")).alias("worst_grade"), "rules", "lead_finding_id", "lead_rule",
                          *[_m(F.col(f"delta_{t}")).alias(f"delta_{t}") for t in (*TAXES, "total")],
                          _m(F.when(~F.col("cancelled") & (F.col("delta_total") > 0), F.col("delta_total"))
                             .otherwise(F.lit(0))).alias("at_stake"),
                          F.col("delta_informational"),
                          F.lit(rule_set_version).alias("rule_set_version"),
                          F.lit(rtc_seq).cast("bigint").alias("rtc_seq"), *stamp))
    item_audit = item_audit.select(*[F.col(n).cast(t) for n, t in G.ITEM_AUDIT_COLUMNS]).persist()

    per_note = item_audit.groupBy("chave_acesso").agg(
        F.count(F.lit(1)).cast("int").alias("items"),
        F.sum(F.when(F.col("findings") > 0, 1).otherwise(0)).cast("int").alias("items_with_findings"),
        F.sum("findings").cast("int").alias("item_findings"),
        F.sum("gap_findings").cast("int").alias("item_gaps"),
        F.min(_grade_rank(F.col("worst_grade"))).alias("_irank"),
        _m(F.sum(_z(F.col("delta_total")))).alias("delta_items_total"),
        _m(F.sum("at_stake")).alias("at_stake"))
    e01 = f_note.where(F.col("rule_id") == "E01").select(
        "chave_acesso", *[F.col(f"delta_{t}").alias(f"delta_note_{t}") for t in (*TAXES, "total")])
    n_agg = f_note.groupBy("chave_acesso").agg(
        F.count(F.lit(1)).cast("int").alias("note_findings"),
        F.sum(F.when(F.col("authorizer_gap"), 1).otherwise(0)).cast("int").alias("note_gaps"),
        F.min(_grade_rank(F.col("grade"))).alias("_nrank"),
        F.array_sort(F.collect_set("rule_id")).alias("note_rules"))
    note_audit = (notes.join(per_note, "chave_acesso", "left").join(n_agg, "chave_acesso", "left")
                  .join(e01, "chave_acesso", "left")
                  .select("chave_acesso", "_issue_month", "dt_emissao", "modelo", "emit_cnpj", "emit_uf", "dest_uf",
                          "fin_nfe", "_batch_id", "cancelled", _z(F.col("items")).alias("items"),
                          _z(F.col("items_with_findings")).alias("items_with_findings"),
                          (_z(F.col("item_findings")) + _z(F.col("note_findings"))).alias("findings"),
                          _z(F.col("note_findings")).alias("note_findings"),
                          (_z(F.col("item_gaps")) + _z(F.col("note_gaps"))).alias("gap_findings"),
                          _grade_of(F.least(F.coalesce(F.col("_irank"), F.lit(99)),
                                            F.coalesce(F.col("_nrank"), F.lit(99)))).alias("worst_grade"),
                          "note_rules", *[_m(F.col(c)).alias(c) for c in ("v_nf", "v_cbs", "v_ibs_uf", "v_ibs_mun")],
                          _m(_z(F.col("delta_items_total"))).alias("delta_items_total"),
                          _m(_z(F.col("at_stake"))).alias("at_stake"),
                          *[F.col(f"delta_note_{t}") for t in (*TAXES, "total")], *stamp))
    note_audit = note_audit.select(*[F.col(n).cast(t) for n, t in G.NOTE_AUDIT_COLUMNS]).persist()

    live = item_audit.where(~F.col("cancelled"))

    def risk(df, keys):
        return df.groupBy(*keys).agg(
            F.count(F.lit(1)).alias("items"),
            F.sum(F.when(F.col("findings") > 0, 1).otherwise(0)).alias("items_with_findings"),
            F.sum("findings").alias("findings"),
            *[F.sum(f"findings_{g}").alias(f"findings_{g}") for g in ("critical", "major", "minor")],
            F.sum("gap_findings").alias("gap_findings"), _m(F.sum("v_tax")).alias("v_tax"),
            *[_m(F.sum(_z(F.col(f"delta_{t}")))).alias(f"delta_{t}") for t in (*TAXES, "total")],
            _m(F.sum("at_stake")).alias("at_stake"),
            F.coalesce(F.max("delta_informational"), F.lit(False)).alias("delta_informational"))

    def conformity():
        return F.round(F.lit(100) * (F.col("items") - F.col("items_with_findings")) / F.col("items"), 2)

    live_notes = note_audit.where(~F.col("cancelled")).groupBy("_issue_month", "emit_cnpj").agg(
        F.count(F.lit(1)).alias("notes"),
        F.sum(F.when(F.col("findings") > 0, 1).otherwise(0)).alias("notes_with_findings"))
    rank_w = Window.partitionBy("_issue_month").orderBy(F.desc("at_stake"), F.desc("findings"), "emit_cnpj")
    issuer = (risk(live, ["_issue_month", "emit_cnpj", "emit_uf"])
              .join(live_notes, ["_issue_month", "emit_cnpj"], "left")
              .withColumn("conformity_pct", conformity())
              .withColumn("rank_at_stake", F.row_number().over(rank_w)).select("*", *stamp))
    code = risk(live, ["_issue_month", "cclasstrib", "cst_ibscbs"]).withColumn("conformity_pct", conformity()) \
        .select("*", *stamp)

    status = note_audit.select("chave_acesso", "cancelled")
    leads = live.where(F.col("lead_finding_id").isNotNull()).select(
        F.col("lead_finding_id").alias("finding_id"), F.col("delta_total").alias("_lead_delta"),
        F.col("at_stake").alias("_lead_stake"))
    rule = (findings.join(status, "chave_acesso").where(~F.col("cancelled")).join(leads, "finding_id", "left")
            .withColumn("unit", F.when(F.col("n_item").isNull(), "note").otherwise("item"))
            .groupBy("_issue_month", "rule_id", "family", "level", "grade", "unit").agg(
                F.count(F.lit(1)).alias("findings"),
                F.sum(F.when(F.col("authorizer_gap"), 1).otherwise(0)).alias("gap_findings"),
                *[_m(F.sum(F.col(f"delta_{t}"))).alias(f"delta_{t}") for t in (*TAXES, "total")],
                F.count("_lead_delta").alias("lead_findings"),
                _m(F.coalesce(F.sum("_lead_delta"), F.lit(0))).alias("lead_delta_total"),
                _m(F.coalesce(F.sum("_lead_stake"), F.lit(0))).alias("lead_at_stake"),
                F.coalesce(F.max("delta_informational"), F.lit(False)).alias("delta_informational"))
            .select("*", *stamp))

    def shaped(df, cols):
        return df.select(*[F.col(n).cast(t) for n, t in cols])

    return {G.ITEM_AUDIT_TABLE: item_audit, G.NOTE_AUDIT_TABLE: note_audit,
            G.RISK_ISSUER_TABLE: shaped(issuer, G.RISK_ISSUER_COLUMNS).persist(),
            G.RISK_CODE_TABLE: shaped(code, G.RISK_CODE_COLUMNS).persist(),
            G.RISK_RULE_TABLE: shaped(rule, G.RISK_RULE_COLUMNS).persist()}


# ------------------------------------------------------------------------------------------------- checks
def _by_month(df, **measures) -> dict[int, dict[str, Any]]:
    from pyspark.sql import functions as F

    rows = df.groupBy("_issue_month").agg(*[F.coalesce(expr, F.lit(0)).alias(name)
                                            for name, expr in measures.items()]).collect()
    return {int(r["_issue_month"]): {k: r[k] for k in measures} for r in rows}


def compare_months(left: dict[int, dict[str, Any]], right: dict[int, dict[str, Any]], label: str,
                   months: list[int]) -> list[dict[str, Any]]:
    """Measures that differ between two per-month dicts (a month missing on one side counts as zeros)."""
    out = []
    for m in months:
        a, b = left.get(m, {}), right.get(m, {})
        for k in sorted(set(a) | set(b)):
            va, vb = a.get(k, 0) or 0, b.get(k, 0) or 0
            if Decimal(str(va)) != Decimal(str(vb)):
                out.append({"check": label, "month": m, "measure": k, "left": str(va), "right": str(vb)})
    return out


def reconcile(frames: dict[str, Any], items, notes, findings, months: list[int]) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F

    ia, na = frames[G.ITEM_AUDIT_TABLE], frames[G.NOTE_AUDIT_TABLE]
    s = F.sum
    out = compare_months(
        _by_month(items, items=F.count(F.lit(1)), v_cbs=s("v_cbs"), v_ibs_uf=s("v_ibs_uf"), v_ibs_mun=s("v_ibs_mun")),
        _by_month(ia, items=F.count(F.lit(1)), v_cbs=s("v_cbs"), v_ibs_uf=s("v_ibs_uf"), v_ibs_mun=s("v_ibs_mun")),
        "silver_items = item_audit", months)
    out += compare_months(_by_month(notes, notes=F.count(F.lit(1)), v_nf=s("v_nf")),
                          _by_month(na, notes=F.count(F.lit(1)), v_nf=s("v_nf")), "silver_notes = note_audit", months)
    def merged(a, b):
        return {m: {**a.get(m, {}), **b.get(m, {})} for m in months}

    out += compare_months(
        merged(_by_month(findings.where(F.col("n_item").isNotNull()), item_findings=F.count(F.lit(1))),
               _by_month(findings.where(F.col("n_item").isNull()), note_findings=F.count(F.lit(1)))),
        merged(_by_month(ia, item_findings=s("findings")), _by_month(na, note_findings=s("note_findings"))),
        "current findings = gold findings", months)
    live = ia.where(~F.col("cancelled"))
    base = _by_month(live, items=F.count(F.lit(1)), findings=s("findings"), at_stake=s("at_stake"),
                     delta_total=s("delta_total"), v_tax=s("v_tax"))
    for table in (G.RISK_ISSUER_TABLE, G.RISK_CODE_TABLE):
        out += compare_months(base, _by_month(frames[table], items=s("items"), findings=s("findings"),
                                              at_stake=s("at_stake"), delta_total=s("delta_total"),
                                              v_tax=s("v_tax")), f"item_audit = {table}", months)
    rule_items = frames[G.RISK_RULE_TABLE].where(F.col("unit") == "item")
    out += compare_months({m: {"findings": v["findings"], "at_stake": v["at_stake"], "delta_total": v["delta_total"]}
                           for m, v in base.items()},
                          _by_month(rule_items, findings=s("findings"), at_stake=s("lead_at_stake"),
                                    delta_total=s("lead_delta_total")),
                          f"item_audit = {G.RISK_RULE_TABLE} (lead share)", months)
    return out


def recompute_deltas(spark, findings, items_all, notes_all, item_audit, months: list[int]
                     ) -> tuple[int, list[dict[str, Any]]]:
    """Recompute every finding's Δ from silver (gold_recompute, independent of the engine) and the lead Δ per month."""
    from pyspark.sql import functions as F

    with_delta = findings.where(F.col("delta_total").isNotNull()).select(
        "finding_id", "chave_acesso", "n_item", "_issue_month", "rule_id", "expected", "rtc_seq", "dt_emissao",
        *[f"delta_{t}" for t in (*TAXES, "total")])
    item_rows = with_delta.where(F.col("n_item").isNotNull()).join(
        items_all.select(*KEY, *[c for c in GR.ITEM_FIELDS if c != "dt_emissao"]),
        KEY, "left").collect()
    note_ids = with_delta.where(F.col("n_item").isNull()).select("chave_acesso").distinct()
    sums = (items_all.join(note_ids, "chave_acesso", "left_semi").groupBy("chave_acesso")
            .agg(*[F.sum(_z(F.col(f"v_{t}"))).cast(G.M).alias(f"s_{t}") for t in TAXES]))
    note_rows = (with_delta.where(F.col("n_item").isNull())
                 .join(notes_all.select("chave_acesso", *[F.col(f"v_{t}").alias(f"nv_{t}") for t in TAXES]),
                       "chave_acesso", "left").join(sums, "chave_acesso", "left").collect())
    rates = ([r.asDict() for r in spark.table(R.RATE_SEED_VIEW).select(
        "tax", "rate", "valid_from", "valid_to", "_valid_from_seq", "_valid_to_seq").collect()]
             if spark.catalog.tableExists(R.RATE_SEED_VIEW) else [])

    mismatches: list[dict[str, Any]] = []
    recomputed: dict[str, Decimal] = {}
    for r in [*item_rows, *note_rows]:
        row = r.asDict()
        try:
            if row["rule_id"] == "E01":
                note = {**{f"s_{t}": row[f"s_{t}"] for t in TAXES}, **{f"v_{t}": row[f"nv_{t}"] for t in TAXES}}
                got = GR.recompute("E01", {}, row["expected"], note=note)
            else:
                rates_t = None
                if row["rule_id"] in ("B01", "B02"):
                    rates_t = {t: GR.rate_on(rates, t, row["dt_emissao"], int(row["rtc_seq"])) for t in TAXES}
                got = GR.recompute(row["rule_id"], row, row["expected"], rates=rates_t)
        except (KeyError, ValueError) as exc:
            mismatches.append({"finding_id": row["finding_id"], "rule_id": row["rule_id"], "error": str(exc)})
            continue
        recomputed[row["finding_id"]] = got["total"]
        diff = GR.compare(row, got)
        if diff:
            mismatches.append({"finding_id": row["finding_id"], "rule_id": row["rule_id"], "columns": diff,
                               "stored": {k: str(row[f"delta_{k}"]) for k in diff},
                               "recomputed": {k: str(got[k]) for k in diff}})

    leads = item_audit.where(F.col("lead_finding_id").isNotNull()).select(
        "_issue_month", "lead_finding_id", "delta_total").collect()
    gold_sum: dict[int, Decimal] = defaultdict(Decimal)
    rec_sum: dict[int, Decimal] = defaultdict(Decimal)
    for r in leads:
        gold_sum[int(r["_issue_month"])] += r["delta_total"]
        rec_sum[int(r["_issue_month"])] += GR.z(recomputed.get(r["lead_finding_id"]))
    for m in months:
        if gold_sum[m] != rec_sum[m]:
            mismatches.append({"month": m, "measure": "lead delta_total", "gold": str(gold_sum[m]),
                               "recomputed": str(rec_sum[m])})
    return len(item_rows) + len(note_rows), mismatches


# ------------------------------------------------------------------------------------------------- batch index
def batch_index(spark, ctrl, *, auditable: dict[str, str], included: set[str], runs: list[dict[str, Any]],
                promoted: set[str], run_id: str, built: datetime) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F

    status = {b["batch_id"]: b["status"] for b in ctrl.batches(PIPELINE)}
    ia = spark.table(G.ITEM_AUDIT_TABLE).groupBy("_batch_id").agg(
        F.count(F.lit(1)).alias("items"), F.sum("findings").alias("item_findings"),
        F.sum(F.when(F.col("findings") > 0, 1).otherwise(0)).alias("items_with_findings"),
        F.sum("findings_critical").alias("findings_critical"), F.sum("gap_findings").alias("item_gaps"),
        _m(F.sum(_z(F.col("delta_total")))).alias("delta_total"), _m(F.sum("at_stake")).alias("at_stake"))
    na = spark.table(G.NOTE_AUDIT_TABLE).groupBy("_batch_id").agg(
        F.count(F.lit(1)).alias("notes"), F.sum(F.when(F.col("cancelled"), 1).otherwise(0)).alias("notes_cancelled"),
        F.sum("note_findings").alias("note_findings"),
        F.sum("gap_findings").alias("gaps"), F.array_sort(F.collect_set("_issue_month")).alias("issue_months"))
    gold = {r["_batch_id"]: r.asDict() for r in ia.join(na, "_batch_id", "full").collect()}
    latest = max(runs, key=lambda r: r["finished_at"]) if runs else None
    last_whole: dict[str, dict[str, Any]] = {}
    for r in sorted(runs, key=lambda r: r["finished_at"]):
        for b in r["batch_ids"] or []:
            last_whole[b] = r

    out = []
    for b in sorted(set(auditable) | set(gold)):
        g = gold.get(b, {})
        audited = b in included
        rs = latest["rule_set_version"] if latest and audited else None
        sealed, reasons = G.conferido(reconciled=status.get(b) == "RECONCILED", audited=audited,
                                      promoted=rs in promoted, gold_reconciled=audited and b in gold)
        lw = last_whole.get(b)
        out.append({
            "_batch_id": b, "issue_months": g.get("issue_months") or [], "notes": g.get("notes") or 0,
            "notes_cancelled": g.get("notes_cancelled") or 0, "items": g.get("items") or 0,
            "silver_run_id": auditable.get(b), "reconciled": status.get(b) == "RECONCILED", "audited": audited,
            "last_audit_run_id": lw["audit_run_id"] if lw else None,
            "last_audited_at": lw["finished_at"] if lw else None, "rule_set_version": rs,
            "rule_set_promoted": rs in promoted, "rtc_seq": latest["rtc_seq"] if latest and audited else None,
            "rtc_sha": latest["rtc_sha"] if latest and audited else None,
            "findings": (g.get("item_findings") or 0) + (g.get("note_findings") or 0),
            "items_with_findings": g.get("items_with_findings") or 0,
            "findings_critical": g.get("findings_critical") or 0, "gap_findings": g.get("gaps") or 0,
            "delta_total": g.get("delta_total") or Decimal("0.00"), "at_stake": g.get("at_stake") or Decimal("0.00"),
            "gold_reconciled": audited and b in gold, "conferido": sealed, "not_conferido": reasons,
            "_gold_run_id": run_id, "built_at": built})
    return out


# ------------------------------------------------------------------------------------------------- serving
def serving_frame(df, table: str):
    """Spark mart -> Polars frame in the serving shape (arrays joined with commas, maps as JSON)."""
    import polars as pl
    from pyspark.sql import functions as F

    cols = G.serving_columns(table)
    exprs = []
    for n, t in cols:
        if t.startswith("array"):
            exprs.append(F.array_join(F.col(n).cast("array<string>"), ",").alias(n))
        elif t.startswith("map"):
            exprs.append(F.to_json(F.col(n)).alias(n))
        elif t == "timestamp":            # ISO with the offset: no time zone guess between Spark and Postgres
            exprs.append(F.date_format(F.col(n), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX").alias(n))
        else:
            exprs.append(F.col(n))
    sel = df.select(*exprs)
    if table == G.ITEM_AUDIT_TABLE:
        sel = sel.where(F.col("findings") > 0)
    rows = [r.asDict() for r in sel.collect()]
    return pl.DataFrame(rows, schema={n: _pl_type(t) for n, t in cols}, orient="row")


def _pl_type(t: str):
    import polars as pl

    return {"string": pl.Utf8, "int": pl.Int32, "bigint": pl.Int64, "date": pl.Date,
            "timestamp": pl.Utf8, "boolean": pl.Boolean, G.M: pl.Decimal(15, 2),
            "decimal(7,2)": pl.Decimal(7, 2)}.get(t, pl.Utf8)


def publish_serving(conn, frames: dict[str, Any], build_row: dict[str, Any], *, months: list[int], full: bool,
                    task: TaskRun | None = None) -> dict[str, int]:
    """Replace the months (all on --full) of the serving copy in ONE transaction; parity with the frames before the
    commit (a BLOCK rolls the transaction back). Returns rows written per serving table."""
    import json

    import polars as pl

    from pipelines.commons.pg import copy_frame

    written: dict[str, int] = {}
    with conn.transaction(), conn.cursor() as cur:
        for sql in G.serving_ddl():
            cur.execute(sql)
        for table, pg in G.SERVING_TABLES.items():
            if table == G.GOLD_BUILD_TABLE:
                continue
            df = frames[table]
            if table in G.MONTH_TABLES and not full:
                cur.execute(f"DELETE FROM {pg} WHERE {G.month_predicate(months)}")
            else:
                cur.execute(f"DELETE FROM {pg}")
            written[pg] = copy_frame(cur, pg, df)
        mismatch = []
        for table, pg in G.SERVING_TABLES.items():
            if table == G.GOLD_BUILD_TABLE:
                continue
            df = frames[table]
            where = f" WHERE {G.month_predicate(months)}" if table in G.MONTH_TABLES and not full else ""
            measure = "findings" if "findings" in df.columns else None
            cur.execute(f"SELECT count(*), coalesce(sum({measure}), 0) FROM {pg}{where}" if measure
                        else f"SELECT count(*), 0 FROM {pg}{where}")
            n, total = cur.fetchone()
            exp_total = int(df[measure].sum() or 0) if measure else 0
            if n != df.height or int(total) != exp_total:
                mismatch.append({"table": pg, "rows": [n, df.height], "findings": [int(total), exp_total]})
        if task is not None:
            task.check("nfe.gold_serving_parity", not mismatch, observed=len(mismatch), threshold=0,
                       message="the Postgres serving copy holds the rows and findings of the Delta marts it copies",
                       mismatches=mismatch)
        elif mismatch:
            raise RuntimeError(f"serving parity: {mismatch}")
        row = {**build_row, "serving_rows": json.dumps(written)}
        cols = [n for n, _ in G.GOLD_BUILD_COLUMNS]
        def cell(v):
            if isinstance(v, list):
                return ",".join(map(str, v))
            return v.isoformat() if isinstance(v, datetime) else v
        bdf = pl.DataFrame([{c: cell(row[c]) for c in cols}],
                           schema={n: _pl_type(t) for n, t in G.GOLD_BUILD_COLUMNS}, orient="row")
        copy_frame(cur, G.SERVING_TABLES[G.GOLD_BUILD_TABLE], bdf)
    return written


# ------------------------------------------------------------------------------------------------- run
def run_gold(task: TaskRun, spark, ctrl, *, full: bool = False, serve=None, now: datetime | None = None
             ) -> dict[str, Any]:
    """`serve(frames, build_row, months, full) -> rows per table` publishes the serving copy (None: skip it)."""
    from pyspark.sql import functions as F

    started = now or datetime.now(UTC)
    run_id = task.ctx.run_id
    if not spark.catalog.tableExists(A.FINDING_TABLE) or not spark.catalog.tableExists(M.ITEM_TABLE):
        raise TaskSkipped("no findings yet (run nfe06_audit first)")
    first = not spark.catalog.tableExists(G.GOLD_BUILD_TABLE)
    ensure_gold(spark)

    runs = audit_runs(spark)
    pending = G.pending_runs(runs, consumed_runs(spark))
    auditable = auditable_batches(spark, ctrl)
    audited, _, _ = audited_state(spark)
    included = {b for b, run in auditable.items() if audited.get(b) == run}
    unaudited = sorted(set(auditable) - included)
    task.check("nfe.gold_batch_unaudited", not unaudited, observed=len(unaudited), threshold=0,
               message="reconciled batches whose current silver rows no audit has read yet are left out of the gold",
               batches=unaudited[:20])
    if not included:
        raise TaskSkipped("no batch audited at its current silver run")

    items_all = spark.table(M.ITEM_TABLE).where(F.col("_batch_id").isin(sorted(included)))
    if full or first:
        months = sorted(int(r["_issue_month"]) for r in items_all.select("_issue_month").distinct().collect())
    else:
        months = sorted({int(m) for r in pending for m in (r["issue_months"] or [])}
                        | cancelled_months(spark, sorted({b for r in pending for b in (r["batch_ids"] or [])})))
    log_event(task.log, "gold_scope", f"{len(pending)} audit runs pending, months {months}",
              pending=[r["audit_run_id"] for r in pending], months=months, full=full, first=first,
              included=len(included), unaudited=unaudited)
    if not months:
        raise TaskSkipped(f"gold up to date: {len(runs)} audit runs consumed")

    latest = max(runs, key=lambda r: r["finished_at"])
    promoted = promoted_versions(spark)
    current = spark.table(A.CURRENT_VIEW).where(F.col("_issue_month").isin(months))
    bad = [r.asDict() for r in current.groupBy("rule_set_version").count().collect()
           if r["rule_set_version"] not in promoted]
    task.check("nfe.gold_rule_set_unpromoted", not bad, observed=sum(b["count"] for b in bad), threshold=0,
               message="every current finding of the months comes from a promoted rule set (ADR 0013 §6); the gold "
                       "keeps its last good build", unpromoted=bad, promoted=sorted(promoted))

    notes_all = spark.table(M.NOTA_TABLE).where(F.col("_batch_id").isin(sorted(included)))
    status = spark.table(M.NOTA_STATUS_VIEW).select("chave_acesso", (F.col("status") == "cancelada").alias("cancelled"))
    notes = (notes_all.where(F.col("_issue_month").isin(months)).select(*NOTE_SILVER)
             .join(status, "chave_acesso", "left")
             .withColumn("cancelled", F.coalesce(F.col("cancelled"), F.lit(False))).persist())
    note_attrs = notes.select("chave_acesso", "dt_emissao", "modelo", "emit_cnpj", "emit_uf", "dest_uf", "fin_nfe",
                              "cancelled")
    items = (items_all.where(F.col("_issue_month").isin(months)).select(*ITEM_SILVER)
             .join(note_attrs, "chave_acesso", "inner").persist())
    fcols = ["finding_id", "chave_acesso", "n_item", "_issue_month", "dt_emissao", "rule_id", "family", "level",
             "grade", "authorizer_gap", "expected", "rule_set_version", "rtc_seq",
             *[f"delta_{t}" for t in (*TAXES, "total")], "delta_informational"]
    cur_f = current.select(*fcols)
    item_f = cur_f.where(F.col("n_item").isNotNull()).join(items.select(*KEY), KEY, "left_semi")
    note_f = cur_f.where(F.col("n_item").isNull()).join(notes.select("chave_acesso"), "chave_acesso", "left_semi")
    findings = item_f.unionByName(note_f).persist()
    orphans = current.count() - findings.count()
    task.check("nfe.gold_orphan_findings", orphans == 0, observed=orphans, threshold=0,
               message="current findings whose item (note) is not in the silver of an audited batch are left out")

    frames = build_frames(spark, items, notes, findings, rule_set_version=latest["rule_set_version"],
                          rtc_seq=int(latest["rtc_seq"]), run_id=run_id, built=started)
    diffs = reconcile(frames, items, notes, findings, months)
    task.check("nfe.gold_reconcile", not diffs, observed=len(diffs), threshold=0,
               message="per month: gold items/notes and declared tax = silver, gold findings = current findings, the "
                       "marts add up to item_audit", diffs=diffs[:20])
    recomputed, mism = recompute_deltas(spark, findings, items_all, notes_all, frames[G.ITEM_AUDIT_TABLE], months)
    task.check("nfe.gold_delta_recompute", not mism, observed=len(mism), threshold=0,
               message="every finding's Δ recomputed from silver (gold_recompute, independent of the engine) equals "
                       "the stored Δ; the lead Δ per month equals the gold's", recomputed=recomputed,
               mismatches=mism[:20])

    pred = G.month_predicate(months)
    for table in G.MONTH_TABLES:
        (frames[table].write.format("delta").mode("overwrite").option("replaceWhere", pred).saveAsTable(table))
    index = batch_index(spark, ctrl, auditable=auditable, included=included, runs=runs, promoted=promoted,
                        run_id=run_id, built=started)
    idx_df = spark.createDataFrame(index, G.ddl(G.BATCH_INDEX_COLUMNS))
    idx_df.write.format("delta").mode("overwrite").saveAsTable(G.BATCH_INDEX_TABLE)
    frames[G.BATCH_INDEX_TABLE] = spark.table(G.BATCH_INDEX_TABLE)

    ia = frames[G.ITEM_AUDIT_TABLE]
    totals = ia.agg(F.count(F.lit(1)).alias("items"), F.sum("findings").alias("f"),
                    F.max("dt_emissao").alias("max_dt")).first()
    n_notes = frames[G.NOTE_AUDIT_TABLE].count()
    note_findings = frames[G.NOTE_AUDIT_TABLE].agg(F.sum("note_findings")).first()[0] or 0
    build_row = {
        "_gold_run_id": run_id, "full_build": bool(full or first), "months": months,
        "audit_run_ids": sorted(r["audit_run_id"] for r in (runs if (full or first) else pending)),
        "batches": len(included), "items": totals["items"], "notes": n_notes,
        "findings": int(totals["f"] or 0) + int(note_findings), "recomputed": recomputed,
        "recompute_mismatches": len(mism), "reconciled": True, "rule_set_version": latest["rule_set_version"],
        "rtc_seq": int(latest["rtc_seq"]), "max_issue_date": totals["max_dt"], "serving_rows": {},
        "started_at": started, "finished_at": datetime.now(UTC)}
    serving: dict[str, int] = {}
    if serve is not None:
        frames_pg = {t: serving_frame(frames[t], t) for t in G.SERVING_TABLES if t != G.GOLD_BUILD_TABLE}
        serving = serve(frames_pg, build_row, months, bool(full or first))
    build_row["serving_rows"] = serving
    build_row["finished_at"] = datetime.now(UTC)
    (spark.createDataFrame([build_row], G.ddl(G.GOLD_BUILD_COLUMNS)).write.format("delta").mode("append")
     .saveAsTable(G.GOLD_BUILD_TABLE))
    for name in G.TABLES:
        record_table_stats(task, spark, name, "gold", count_rows=True)

    issuers = frames[G.RISK_ISSUER_TABLE]
    at_stake = ia.agg(F.sum("at_stake")).first()[0] or Decimal("0")
    sealed = sum(1 for r in index if r["conferido"])
    task.set(rows_in=totals["items"], rows_out=totals["items"])
    task.metric(months=months, audit_runs=len(build_row["audit_run_ids"]), items=totals["items"], notes=n_notes,
                findings=build_row["findings"], items_with_findings=ia.where("findings > 0").count(),
                at_stake=float(at_stake), issuers=issuers.select("emit_cnpj").distinct().count(),
                recomputed=recomputed, batches=len(index), batches_conferido=sealed, serving_rows=serving,
                rule_set_version=latest["rule_set_version"], rtc_seq=int(latest["rtc_seq"]),
                max_issue_date=str(totals["max_dt"]), full=bool(full or first))
    log_event(task.log, "gold_done", f"gold months {months}: {totals['items']} items, {build_row['findings']} "
              f"findings, at stake {at_stake}, {recomputed} Δ recomputed, {sealed}/{len(index)} batches conferido",
              months=months, serving=serving)
    for df in (*[frames[t] for t in G.MONTH_TABLES], findings, items, notes):
        df.unpersist()
    return {"months": months, "items": totals["items"], "notes": n_notes, "findings": build_row["findings"],
            "recomputed": recomputed, "index": index, "serving": serving, "at_stake": at_stake,
            "pending": [r["audit_run_id"] for r in pending]}


def pg_serve(task: TaskRun):
    def serve(frames, build_row, months, full):
        from pipelines.commons.pg import connect

        with connect() as conn:
            return publish_serving(conn, frames, build_row, months=months, full=full, task=task)
    return serve


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--full", action="store_true", help="rebuild every month of every audited batch")
    parser.add_argument("--no-serve", action="store_true", help="do not write the Postgres serving copy")
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.ctrl import DeltaCtrl

        with spark_session(TASK_ID, master=args.master, conf=SPARK_CONF) as spark:
            run_gold(task, spark, DeltaCtrl(spark).ensure(), full=args.full,
                     serve=None if args.no_serve else pg_serve(task))

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="gold",
                    params={"full": args.full, "serve": not args.no_serve, "master": args.master})


if __name__ == "__main__":
    sys.exit(main())
