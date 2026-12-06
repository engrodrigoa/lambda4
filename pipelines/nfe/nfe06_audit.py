"""nfe06 - audit engine L0/L1: silver items x RTC reference (as of one table version) x rule catalog -> fiscal findings
(`nfe_findings.finding`), coverage per rule (`rule_coverage`) and one `audit_batch` row per run (milestone 3c,
ADR 0013, ADR 0014).

    python -m pipelines.nfe.nfe06_audit
    python -m pipelines.nfe.nfe06_audit --full            # every reconciled batch again (same ids: nothing changes)

**Scope comes from state, not from the trigger** (ADR 0013 §4, `audit_model.plan_scope`):
  * delivery batches RECONCILED in `ctrl.delivery_batch` that no audit has read yet (`batch`), or whose silver rows
    were reloaded since (`silver_reload`: another silver `_run_id`);
  * a new RTC table version since the last audit (`rtc_version`): the items of already audited batches whose
    classification code (or NCM list, reduction, annex item, DF-e type, treatment) changed in (last, current], within
    the changed rows' validity; a changed CST, tax or reference rate takes every item issued in its window;
  * a new rule set version (`rule_set`): every item (the rules' checks changed).
Nothing pending -> exit 99.

**One run, one set of versions, one MERGE.** The run audits as of the last mirrored `_rtc_seq` with the repository's
rule set, which must be the one `nfe05_ref_sync` loaded (BLOCK `nfe.audit_rule_set_mismatch`). Every rule judges
every item in scope; failures become findings with a deterministic `finding_id`. One Delta MERGE inserts the new ids
and supersedes, in the same commit, the current findings of the scope that this run did not produce again: replaced
(`superseded_by` = the new finding of the same item and rule) or cleared (the item passes now). A rerun with the same
versions produces the same ids: nothing is written (idempotent without deletes).

Writes, in order: findings (MERGE), coverage (replaceWhere by run), `audit_batch` (last: the run is complete when
it is there). BLOCKs: no reference (`nfe.audit_reference_missing`), rule set not loaded or different
(`nfe.audit_rule_set_mismatch`), two reference rows of one key in force on the same day (`nfe.audit_ref_overlap`),
an item evaluated more or less than once per rule (`nfe.audit_coverage_balance`). WARN: items not judged because a
field a rule requires is missing (`nfe.audit_missing_fields`, coverage, never a silent pass).
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from typing import Any

from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import spark_session
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe import audit_model as A
from pipelines.nfe import audit_rules as AR
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE

TASK_ID = "nfe06_audit"
SPARK_CONF = {"spark.sql.shuffle.partitions": "8", "spark.sql.parquet.compression.codec": "zstd"}
# reference tables whose changed rows put every item issued in their window in the re-audit scope
GLOBAL_TABLES = ("situacao_tributaria", "tributo", "tributo_situacao_tributaria", "aliquota_referencia")


def _q(text: str) -> str:
    return text.replace("'", "''")


# ------------------------------------------------------------------------------------------------- tables
def location(table: str) -> str:
    s = get_settings()
    return s.lake_uri(s.bucket_gold, A.FINDINGS_DATABASE, table.split(".", 1)[1])


def ensure_findings(spark) -> None:
    s = get_settings()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {A.FINDINGS_DATABASE} COMMENT 'NF-e fiscal findings of the auditor "
              f"(ADR 0013)' LOCATION '{s.lake_uri(s.bucket_gold, A.FINDINGS_DATABASE)}/'")
    spark.sql(A.create_table_sql(A.FINDING_TABLE, A.FINDING_COLUMNS, location(A.FINDING_TABLE),
                                 "fiscal findings: one failed rule x item x versions, append-only + supersede",
                                 partition="_issue_month", properties=A.TABLE_PROPERTIES))
    spark.sql(A.create_table_sql(A.COVERAGE_TABLE, A.COVERAGE_COLUMNS, location(A.COVERAGE_TABLE),
                                 "audit run x rule x issue month: in scope, evaluated, not judged, failed"))
    spark.sql(A.create_table_sql(A.AUDIT_BATCH_TABLE, A.AUDIT_BATCH_COLUMNS, location(A.AUDIT_BATCH_TABLE),
                                 "one row per audit run: scope, versions and what changed (written last)"))
    for sql in A.views_sql():
        spark.sql(sql)


# ------------------------------------------------------------------------------------------------- state
def latest_rtc(spark) -> tuple[int, str] | None:
    if not spark.catalog.tableExists(R.VERSION_TABLE):
        return None
    row = spark.table(R.VERSION_TABLE).orderBy("_rtc_seq", ascending=False).select("_rtc_seq", "_rtc_sha").first()
    return (int(row["_rtc_seq"]), row["_rtc_sha"]) if row else None


def audited_state(spark) -> tuple[dict[str, str], int | None, str | None]:
    """(batch -> silver run the last audit read, highest rtc_seq audited, rule set of the last audit)."""
    if not spark.catalog.tableExists(A.AUDIT_BATCH_TABLE):
        return {}, None, None
    rows = (spark.table(A.AUDIT_BATCH_TABLE).select("silver_runs", "rtc_seq", "rule_set_version", "finished_at")
            .orderBy("finished_at").collect())
    audited: dict[str, str] = {}
    for r in rows:
        audited.update(r["silver_runs"] or {})
    if not rows:
        return {}, None, None
    return audited, max(int(r["rtc_seq"]) for r in rows), rows[-1]["rule_set_version"]


def auditable_batches(spark, ctrl) -> dict[str, str]:
    """batch -> silver `_run_id` of every batch RECONCILED in ctrl and present in silver."""
    from pyspark.sql import functions as F

    reconciled = {b["batch_id"] for b in ctrl.batches(PIPELINE, {"RECONCILED"})}
    if not reconciled or not spark.catalog.tableExists(M.NOTA_TABLE):
        return {}
    rows = (spark.table(M.NOTA_TABLE).where(F.col("_batch_id").isin(sorted(reconciled)))
            .groupBy("_batch_id").agg(F.max("_run_id").alias("run")).collect())
    return {r["_batch_id"]: r["run"] for r in rows}


# ------------------------------------------------------------------------------------------------- RTC scope
def _window(row: dict[str, Any], prefix: str) -> tuple[date, date | None]:
    return (AR._date(row.get(f"{prefix}_inicio_vigencia")) or date.min, AR._date(row.get(f"{prefix}_fim_vigencia")))


def changed_windows(tables: dict[str, list[dict[str, Any]]], since: int, seq: int
                    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, int]]:
    """Reference rows changed in (since, seq] -> (code windows, global windows, changed rows per table). Pure."""
    def changed(r):
        closed = r["_valid_to_seq"]
        return since < r["_valid_from_seq"] <= seq or (closed is not None and since < closed <= seq)

    code_of = {r["cltr_id"]: r["cltr_cd"] for r in tables.get("classificacao_tributaria", [])}
    cltr_of_ncma: dict[int, set] = defaultdict(set)
    ncma_of_anxo: dict[int, set] = defaultdict(set)
    for r in tables.get("ncm_aplicavel", []):
        cltr_of_ncma[r["ncma_id"]].add(r["ncma_cltr_id"])
        if r.get("ncma_anxo_id") is not None:
            ncma_of_anxo[r["ncma_anxo_id"]].add(r["ncma_id"])
    cltr_of_tpdf: dict[int, set] = defaultdict(set)
    for r in tables.get("tipo_dfe_classificacao", []):
        cltr_of_tpdf[r["tdcl_tpdf_id"]].add(r["tdcl_cltr_id"])
    cltr_of_trtr: dict[int, set] = defaultdict(set)
    for r in tables.get("tratamento_classificacao", []):
        cltr_of_trtr[r["trcl_trtr_id"]].add(r["trcl_cltr_id"])

    codes: list[dict[str, Any]] = []
    glob: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    for table, key in R.RTC_TABLES.items():
        prefix = key[:-3]
        rows = [r for r in tables.get(table, []) if changed(r)]
        counts[table] = len(rows)
        for r in rows:
            start, end = _window(r, prefix)
            if table in GLOBAL_TABLES:
                glob.append({"g_from": start, "g_to": end})
                continue
            if table == "classificacao_tributaria":
                cltr = {r["cltr_id"]}
            elif table in ("percentual_reducao", "tipo_dfe_classificacao", "ncm_aplicavel", "tratamento_classificacao"):
                cltr = {r[{"percentual_reducao": "pere_cltr_id", "tipo_dfe_classificacao": "tdcl_cltr_id",
                           "ncm_aplicavel": "ncma_cltr_id", "tratamento_classificacao": "trcl_cltr_id"}[table]]}
            elif table == "excecao_ncm_aplicavel":
                cltr = cltr_of_ncma.get(r.get("encm_ncma_id"), set())
            elif table == "anexo":
                cltr = {c for n in ncma_of_anxo.get(r["anxo_id"], set()) for c in cltr_of_ncma[n]}
            elif table == "tipo_dfe":
                cltr = cltr_of_tpdf.get(r["tpdf_id"], set())
            elif table == "tratamento_tributario":
                cltr = cltr_of_trtr.get(r["trtr_id"], set())
            else:
                raise ValueError(f"no re-audit scope rule for reference table {table}")
            for c in sorted(cltr):
                if c in code_of:
                    codes.append({"c_code": code_of[c], "c_from": start, "c_to": end})
    uniq = {(c["c_code"], c["c_from"], c["c_to"]): c for c in codes}
    uniq_g = {(g["g_from"], g["g_to"]): g for g in glob}
    return list(uniq.values()), list(uniq_g.values()), counts


def affected_items(spark, items, code_windows: list[dict[str, Any]], global_windows: list[dict[str, Any]]):
    from pyspark.sql import functions as F

    out = spark.createDataFrame([], "chave_acesso string, n_item int")
    if code_windows:
        cw = F.broadcast(spark.createDataFrame(code_windows, "c_code string, c_from date, c_to date"))
        out = out.unionByName(items.join(cw, (F.col("cclasstrib") == F.col("c_code"))
                                         & AR._in_force("c_from", "c_to")).select(*AR.KEY))
    if global_windows:
        gw = F.broadcast(spark.createDataFrame(global_windows, "g_from date, g_to date"))
        out = out.unionByName(items.join(gw, AR._in_force("g_from", "g_to")).select(*AR.KEY))
    return out.distinct()


# ------------------------------------------------------------------------------------------------- findings
def build_findings(fails, spark, rule_set: dict[str, Any], *, rtc_seq: int, rtc_sha: str, scope: str, run_id: str,
                   now: datetime):
    from pyspark.sql import functions as F

    eng = A.engine_params(rule_set)
    until = AR._date(eng.get("delta_informational_until"))
    meta = F.broadcast(spark.createDataFrame(A.rule_meta_rows(rule_set), A.RULE_META_DDL))
    f = fails.join(meta, "rule_id")
    fid = F.sha2(F.concat_ws("|", F.col("chave_acesso"), F.coalesce(F.col("n_item").cast("string"), F.lit("")),
                             F.col("rule_id"), F.col("rule_version").cast("string"), F.col("rule_set_version"),
                             F.lit(rtc_sha), F.to_json("declared"), F.to_json("expected")), 256)
    values = {
        "finding_id": fid,
        "authorizer_gap": F.coalesce(F.col("gap_since").isNotNull() & (F.col("dt_emissao") >= F.col("gap_since"))
                                     & (F.col("modelo") == "55"), F.lit(False)),
        "delta_informational": (F.col("dt_emissao") <= F.lit(until)) if until else F.lit(False),
        "rtc_sha": F.lit(rtc_sha), "rtc_seq": F.lit(rtc_seq).cast("bigint"), "audit_run_id": F.lit(run_id),
        "scope_id": F.lit(scope), "found_at": F.lit(now).cast("timestamp"),
        "superseded_by": F.lit(None).cast("string"), "superseded_at": F.lit(None).cast("timestamp"),
        "supersede_reason": F.lit(None).cast("string"), "content_changed": F.lit(None).cast("boolean"),
    }
    return f.select(*[(values[c] if c in values else F.col(c)).cast(t).alias(c) for c, t in A.FINDING_COLUMNS])


def canonical(m):
    """A map as text, independent of the order of its entries: a map that went through the driver (the merge source
    is collected) can come back in another order, so content is compared on sorted entries."""
    from pyspark.sql import functions as F

    return F.to_json(F.array_sort(F.map_entries(F.col(m) if isinstance(m, str) else m)))


def merge_findings(spark, new, scope_keys, months: list[int], *, rtc_seq: int, rule_set_version: str,
                   now: datetime) -> dict[str, int]:
    """Insert the new ids and supersede the scope's current findings this run did not produce again (ADR 0013 §4)."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    month_list = ", ".join(str(int(m)) for m in months)
    current = spark.table(A.FINDING_TABLE).where(f"superseded_at IS NULL AND _issue_month IN ({month_list})")
    item_keys = scope_keys.select(*AR.KEY)
    note_keys = scope_keys.select("chave_acesso").distinct()
    old = (current.where("n_item IS NOT NULL").join(item_keys, AR.KEY, "left_semi")
           .unionByName(current.where("n_item IS NULL").join(note_keys, "chave_acesso", "left_semi")))
    stale = old.join(new.select("finding_id"), "finding_id", "left_anti")
    succ = new.select(F.col("chave_acesso").alias("s_chave"), F.col("n_item").alias("s_item"),
                      F.col("rule_id").alias("s_rule"), F.col("finding_id").alias("s_id"),
                      F.col("rule_version").alias("s_rv"), canonical("declared").alias("s_d"),
                      canonical("expected").alias("s_e"))
    stale = stale.join(succ, (F.col("chave_acesso") == F.col("s_chave")) & F.col("n_item").eqNullSafe(F.col("s_item"))
                       & (F.col("rule_id") == F.col("s_rule")), "left")
    reason = (F.when(F.col("rtc_seq") != F.lit(rtc_seq), "rtc_version")
              .when((F.col("rule_set_version") != F.lit(rule_set_version))
                    | (F.col("s_rv").isNotNull() & (F.col("rule_version") != F.col("s_rv"))), "rule_version")
              .otherwise("silver_reload"))
    supersede = stale.select(
        F.col("finding_id").alias("merge_key"), F.lit("supersede").alias("_action"), "_issue_month",
        F.col("s_id").alias("superseded_by"), F.lit(now).cast("timestamp").alias("superseded_at"),
        reason.alias("supersede_reason"),
        F.when(F.col("s_id").isNotNull(),
               (canonical("declared") != F.col("s_d")) | (canonical("expected") != F.col("s_e")))
        .alias("content_changed"))
    inserts = new.join(spark.table(A.FINDING_TABLE).select("finding_id"), "finding_id", "left_anti")
    source = (new.withColumn("merge_key", F.col("finding_id")).withColumn("_action", F.lit("insert"))
              .drop(*A.SUPERSEDE_COLUMNS)
              .unionByName(supersede, allowMissingColumns=True))
    # fixed before the target moves, and cut from the engine's lineage: findings grow with the defect rate, not with
    # the volume (ADR 0013 §7), so the source of one run is small enough for the driver
    cols = A.FINDING_COLUMNS + [("merge_key", "string"), ("_action", "string")]
    source = spark.createDataFrame(source.select(*[c for c, _ in cols]).collect(), A.ddl(cols))
    counts = {r["_action"] + ("_succ" if r["has_succ"] else ""): r["n"] for r in
              source.groupBy("_action", F.col("superseded_by").isNotNull().alias("has_succ"))
              .agg(F.count(F.lit(1)).alias("n")).collect()}
    result = {"new": inserts.count(), "replaced": counts.get("supersede_succ", 0),
              "cleared": counts.get("supersede", 0), "in_run": counts.get("insert", 0)}
    if result["new"] == 0 and result["replaced"] == 0 and result["cleared"] == 0:
        return result                                  # nothing to write: no empty commit
    (DeltaTable.forName(spark, A.FINDING_TABLE).alias("t")
     .merge(source.alias("s"), f"t.finding_id = s.merge_key AND t._issue_month IN ({month_list})")
     .whenMatchedUpdate(condition="s._action = 'supersede' AND t.superseded_at IS NULL",
                        set={c: f"s.{c}" for c in A.SUPERSEDE_COLUMNS})
     .whenNotMatchedInsert(condition="s._action = 'insert'", values={c: f"s.{c}" for c, _ in A.FINDING_COLUMNS})
     .execute())
    return result


# ------------------------------------------------------------------------------------------------- coverage
def coverage_rows(grouped: list[dict[str, Any]], in_scope: dict[tuple[str, int], int], rule_set: dict[str, Any], *,
                  run_id: str, scope: str, rtc_seq: int, now: datetime) -> tuple[list[dict[str, Any]], list[str]]:
    """Evaluations grouped by (rule, month, status, reason) -> coverage rows + the (rule, month) that do not balance
    (evaluated + not judged != in scope). Pure."""
    meta = {r["rule_id"]: r for r in A.rule_meta_rows(rule_set)}
    acc: dict[tuple[str, int], Counter] = defaultdict(Counter)
    reasons: dict[tuple[str, int], Counter] = defaultdict(Counter)
    for g in grouped:
        k = (g["rule_id"], g["_issue_month"])
        acc[k][g["status"]] += g["count"]
        if g["status"] == "not_judged":
            reasons[k][g["reason"]] += g["count"]
    rows, unbalanced = [], []
    for rule_id, m in meta.items():
        unit = "note" if rule_id in A.NOTE_RULES else "item"
        for (u, month), n in sorted(in_scope.items()):
            if u != unit:
                continue
            c = acc.get((rule_id, month), Counter())
            if c["pass"] + c["fail"] + c["not_judged"] != n:
                unbalanced.append(f"{rule_id}@{month}: {dict(c)} vs {n}")
            rows.append({"audit_run_id": run_id, "scope_id": scope, "rule_id": rule_id,
                         "rule_version": m["rule_version"], "rule_set_version": m["rule_set_version"], "unit": unit,
                         "_issue_month": month, "in_scope": n, "evaluated": c["pass"] + c["fail"],
                         "passed": c["pass"], "failed": c["fail"], "not_judged": c["not_judged"],
                         "not_judged_reasons": dict(reasons.get((rule_id, month), {})), "rtc_seq": rtc_seq,
                         "recorded_at": now})
    extra = {k for k in acc if k[0] not in meta}
    unbalanced += [f"{r}@{m}: rule not in the catalog" for r, m in sorted(extra)]
    return rows, unbalanced


def _replace_run(spark, table: str, rows: list[dict[str, Any]], columns: list[tuple[str, str]], run_id: str) -> None:
    df = spark.createDataFrame([tuple(r.get(c) for c, _ in columns) for r in rows], A.ddl(columns)).coalesce(1)
    (df.write.format("delta").mode("overwrite").option("replaceWhere", f"audit_run_id = '{_q(run_id)}'")
     .saveAsTable(table))


# ------------------------------------------------------------------------------------------------- run
def run_audit(task: TaskRun, spark, ctrl, *, full: bool = False, rule_set: dict[str, Any] | None = None,
              now: datetime | None = None) -> dict[str, Any]:
    from pyspark.sql import functions as F

    started = now or datetime.now(UTC)
    rule_set = rule_set or R.load_rule_set()
    version, rs_sha = str(rule_set["catalog"]["rule_set_version"]), R.rule_set_sha(rule_set)
    run_id = task.ctx.run_id

    rtc = latest_rtc(spark)
    task.check("nfe.audit_reference_missing", rtc is not None, observed=None, threshold=None,
               message="nfe_ref holds an RTC table version (run nfe05_ref_sync first)")
    rtc_seq, rtc_sha = rtc
    lake_rs = (spark.table(R.RULE_SET_TABLE).where(F.col("rule_set_version") == version).collect()
               if spark.catalog.tableExists(R.RULE_SET_TABLE) else [])
    task.check("nfe.audit_rule_set_mismatch", bool(lake_rs) and lake_rs[0]["rule_set_sha"] == rs_sha,
               observed=None, threshold=None,
               message=f"rule set {version} (sha {rs_sha[:12]}) is the one nfe05_ref_sync loaded into nfe_ref",
               lake=(lake_rs[0]["rule_set_sha"][:12] if lake_rs else None))
    if not spark.catalog.tableExists(M.ITEM_TABLE):
        raise TaskSkipped("nfe_silver.item does not exist yet")

    ensure_findings(spark)
    audited, last_seq, last_rs = audited_state(spark)
    auditable = auditable_batches(spark, ctrl)
    plan = A.plan_scope(auditable=auditable, audited=audited, last_rtc_seq=last_seq, rtc_seq=rtc_seq,
                        last_rule_set=last_rs, rule_set_version=version, full=full)
    log_event(task.log, "audit_scope", f"scope {plan['kinds'] or 'empty'}: {len(plan['batches'])} batches whole"
              + (f", RTC changes in ({plan['rtc_since']}, {rtc_seq}]" if plan["rtc_since"] is not None else ""),
              kinds=plan["kinds"], batches=plan["batches"], rtc_since=plan["rtc_since"], rtc_seq=rtc_seq,
              rule_set_version=version, auditable=len(auditable), audited=len(audited))
    if not plan["kinds"]:
        raise TaskSkipped(f"nothing to audit: {len(auditable)} reconciled batches audited with RTC v{rtc_seq} and "
                          f"rule set {version}")

    ref = AR.load_reference(spark, rtc_seq, rtc_sha, rule_set)
    bad = {t: [list(map(str, k)) for k in v][:10] for t, v in ref.overlap.items() if v}
    task.check("nfe.audit_ref_overlap", not bad, observed=sum(len(v) for v in ref.overlap.values()), threshold=0,
               message="no key has two reference rows in force on the same day (the joins match one row)", keys=bad)

    items_all = spark.table(M.ITEM_TABLE)
    scope_keys = items_all.where(F.col("_batch_id").isin(plan["batches"])).select(*AR.KEY)
    rtc_changes: dict[str, int] = {}
    if plan["rtc_since"] is not None:
        tables = {t: AR.read_mirror(spark, t) for t in R.RTC_TABLES}
        code_w, glob_w, rtc_changes = changed_windows(tables, plan["rtc_since"], rtc_seq)
        old_batches = sorted(b for b in auditable if b in audited and b not in plan["batches"])
        affected = affected_items(spark, items_all.where(F.col("_batch_id").isin(old_batches)), code_w, glob_w)
        scope_keys = scope_keys.unionByName(affected).distinct()
        log_event(task.log, "audit_rtc_scope", f"RTC ({plan['rtc_since']}, {rtc_seq}]: {sum(rtc_changes.values())} "
                  f"changed rows, {len(code_w)} code windows, {len(glob_w)} global windows",
                  changes=rtc_changes, code_windows=len(code_w), global_windows=len(glob_w))
    scope_keys = scope_keys.persist()
    note_keys = scope_keys.select("chave_acesso").distinct()
    notes = spark.table(M.NOTA_TABLE).join(note_keys, "chave_acesso", "left_semi")
    items = AR.with_note_columns(items_all.join(scope_keys, AR.KEY, "left_semi"), notes)
    note_items = items_all.join(note_keys, "chave_acesso", "left_semi")
    referenced = (items.where("fin_nfe = '4' AND chave_referenciada IS NOT NULL")
                  .select(F.col("chave_referenciada").alias("chave_acesso")).distinct())
    originals = items_all.join(referenced, "chave_acesso", "left_semi")

    ctx = AR.enrich(spark, items, ref, rule_set, originals).persist()
    notes_ctx = AR.note_frame(notes, note_items).persist()
    evals = AR.evaluate(ctx, notes_ctx, rule_set).persist()

    in_scope = {("item", r["_issue_month"]): r["n"] for r in
                items.groupBy("_issue_month").agg(F.count(F.lit(1)).alias("n")).collect()}
    in_scope.update({("note", r["_issue_month"]): r["n"] for r in
                     notes.groupBy("_issue_month").agg(F.count(F.lit(1)).alias("n")).collect()})
    n_items = sum(n for (u, _), n in in_scope.items() if u == "item")
    n_notes = sum(n for (u, _), n in in_scope.items() if u == "note")
    if n_items == 0:
        raise TaskSkipped(f"scope {plan['kinds']} has no items")
    grouped = [r.asDict() for r in evals.groupBy("rule_id", "_issue_month", "status", "reason").count().collect()]
    scope = A.scope_id({"kinds": plan["kinds"], "batches": {b: auditable[b] for b in plan["batches"]},
                        "rtc": [plan["rtc_since"], rtc_seq], "rule_set": [version, rs_sha]})
    cov, unbalanced = coverage_rows(grouped, in_scope, rule_set, run_id=run_id, scope=scope, rtc_seq=rtc_seq,
                                    now=started)
    task.check("nfe.audit_coverage_balance", not unbalanced, observed=len(unbalanced), threshold=0,
               message="every rule evaluated every item (note) in scope exactly once: in scope = evaluated + "
                       "not judged", unbalanced=unbalanced[:20])

    fails = evals.where("status = 'fail'")
    new = build_findings(fails, spark, rule_set, rtc_seq=rtc_seq, rtc_sha=rtc_sha, scope=scope, run_id=run_id,
                         now=started)
    new = spark.createDataFrame(new.collect(), A.ddl(A.FINDING_COLUMNS)).persist()     # small; lineage cut here
    months = sorted({m for (_, m) in in_scope})
    merged = merge_findings(spark, new, scope_keys, months, rtc_seq=rtc_seq, rule_set_version=version, now=started)
    _replace_run(spark, A.COVERAGE_TABLE, cov, A.COVERAGE_COLUMNS, run_id)

    by_rule = {r["rule_id"]: r["n"] for r in new.groupBy("rule_id").agg(F.count(F.lit(1)).alias("n")).collect()}
    gaps = new.where("authorizer_gap").count()
    missing = Counter()
    not_judged = Counter()
    for g in grouped:
        if g["status"] == "not_judged":
            not_judged[g["rule_id"]] += g["count"]
            if str(g["reason"]).startswith("missing_"):
                missing[f"{g['rule_id']}:{g['reason']}"] += g["count"]
    task.check("nfe.audit_missing_fields", not missing, observed=sum(missing.values()), threshold=0,
               message="items not judged because a field the rule requires is missing (coverage, shown as not "
                       "audited)", by_rule_reason=dict(missing))

    finished = datetime.now(UTC)
    batch_row = {
        "scope_id": scope, "audit_run_id": run_id, "scope_kinds": plan["kinds"], "batch_ids": plan["batches"],
        "silver_runs": {b: auditable[b] for b in auditable if b in plan["batches"] or b in audited},
        "rtc_seq": rtc_seq, "rtc_sha": rtc_sha, "prev_rtc_seq": last_seq, "rule_set_version": version,
        "rule_set_sha": rs_sha, "issue_months": months, "items_in_scope": n_items, "notes_in_scope": n_notes,
        "evaluations": sum(g["count"] for g in grouped), "findings_in_run": merged["in_run"],
        "findings_new": merged["new"], "findings_replaced": merged["replaced"], "findings_cleared": merged["cleared"],
        "authorizer_gaps": gaps, "started_at": started, "finished_at": finished, "_run_id": run_id}
    _replace_run(spark, A.AUDIT_BATCH_TABLE, [batch_row], A.AUDIT_BATCH_COLUMNS, run_id)
    for name in (A.FINDING_TABLE, A.COVERAGE_TABLE, A.AUDIT_BATCH_TABLE):
        record_table_stats(task, spark, name, "gold", count_rows=True)

    task.set(rows_in=n_items, rows_out=merged["new"])
    task.metric(scope_kinds=plan["kinds"], batches_in_scope=len(plan["batches"]), items_in_scope=n_items,
                notes_in_scope=n_notes, evaluations=batch_row["evaluations"], findings_in_run=merged["in_run"],
                findings_new=merged["new"], findings_replaced=merged["replaced"], findings_cleared=merged["cleared"],
                authorizer_gaps=gaps, findings_by_rule=by_rule, not_judged_by_rule=dict(not_judged),
                rtc_seq=rtc_seq, rtc_changes=rtc_changes, rule_set_version=version)
    log_event(task.log, "audit_done",
              f"{n_items} items / {n_notes} notes judged by {len(A.engine_rules(rule_set))} rules: "
              f"{merged['in_run']} findings ({merged['new']} new, {merged['replaced']} replaced, "
              f"{merged['cleared']} cleared), {gaps} authorizer gaps", findings_by_rule=by_rule,
              scope_id=scope, rtc_seq=rtc_seq, rule_set_version=version)
    for df in (new, evals, notes_ctx, ctx, scope_keys):
        df.unpersist()
    return {**merged, "scope": plan, "scope_id": scope, "items": n_items, "notes": n_notes, "by_rule": by_rule,
            "authorizer_gaps": gaps, "coverage": cov, "rtc_seq": rtc_seq}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--full", action="store_true", help="audit every reconciled batch again")
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.ctrl import DeltaCtrl

        with spark_session(TASK_ID, master=args.master, conf=SPARK_CONF) as spark:
            run_audit(task, spark, DeltaCtrl(spark).ensure(), full=args.full)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="gold",
                    params={"full": args.full, "master": args.master})


if __name__ == "__main__":
    sys.exit(main())
