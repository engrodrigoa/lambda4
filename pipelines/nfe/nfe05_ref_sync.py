"""nfe05 - reference sync: `ref_rtc` (Postgres) -> `nfe_ref.rtc_*` (Delta SCD2 by table version), the rate seed view,
the rule set (catalog + seeds) -> `nfe_ref.rule_set` / `rule_catalog` / `cfop_cst_seed` (milestone 3, ADR 0014).

    python -m pipelines.nfe.nfe05_ref_sync
    python -m pipelines.nfe.nfe05_ref_sync --master local[2]

Order of a run (design 0003 §3.1, reference column):
  1. read `ctrl.rtc_carga` (last load) and every mirrored `ref_rtc` table in ONE repeatable-read transaction, so the
     snapshot is one table version;
  2. BLOCK before any write when the snapshot is broken: row counts differ from what the load recorded
     (`nfe.ref_source_counts`), a key is NULL or repeated (`nfe.ref_key_unique`), the version is older than the last
     one mirrored (`nfe.ref_version_order`). The audit never runs on a half-loaded reference;
  3. a new version (`carga_id` > last `_rtc_seq`): each table gets its SCD2 history rewritten in one commit, then one
     row in `nfe_ref.rtc_version` (written last: the version is complete when it is there);
  4. parity, every run (BLOCK `nfe.ref_parity`): the current rows read back from Delta have the same digest as the
     Postgres snapshot, table by table (design 0003 §3.1, lane 4);
  5. the rate seed view, and its provisions (WARN `nfe.rate_seed_provision`);
  6. the rule set: a `rule_set_version` not yet in the lake is written (catalog and seed rows first, the `rule_set` row
     last); the same version with another content BLOCKs (`nfe.rule_set_unbumped`); the lock file must pin the
     content (WARN `nfe.rule_set_unlocked`, the unit test fails first).

Exit 99 when neither the RTC version nor the rule set changed (parity is still checked). A table added to
`RTC_TABLES` after its version was mirrored is mirrored at that version (its rows start there) and counts as a
change. Idempotent: a rerun after a crash between two writes redoes the version (the `rtc_version` row is missing,
so the tables are rewritten from the history as it was).
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from typing import Any

from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import spark_session
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe import reference as R
from pipelines.nfe.contract import PIPELINE

TASK_ID = "nfe05_ref_sync"
SPARK_CONF = {"spark.sql.shuffle.partitions": "2", "spark.sql.parquet.compression.codec": "zstd"}
NCM_PREFIX = r"^[0-9]{2,8}$"


# ------------------------------------------------------------------------------------------------- source
def read_rtc(conn) -> tuple[dict[str, Any], dict[str, tuple[list[tuple[str, str]], list[dict[str, Any]]]]]:
    """The last `ctrl.rtc_carga` row and every mirrored table, in one repeatable-read snapshot."""
    import psycopg
    from psycopg.rows import dict_row

    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""SELECT carga_id, sha, contract_version, release, database_version, loaded_at, row_counts
                       FROM ctrl.rtc_carga ORDER BY carga_id DESC LIMIT 1""")
        version = cur.fetchone()
        if version is None:
            raise TaskSkipped("ctrl.rtc_carga is empty: rtc_ref has never loaded the reference")
        tables = {}
        for table, key in R.RTC_TABLES.items():
            cur.execute("""SELECT column_name, data_type FROM information_schema.columns
                           WHERE table_schema = 'ref_rtc' AND table_name = %s ORDER BY ordinal_position""", (table,))
            cols = [(r["column_name"], r["data_type"]) for r in cur.fetchall()]
            if not cols:
                tables[table] = ([], [])
                continue
            cur.execute(f'SELECT * FROM ref_rtc."{table}" ORDER BY "{key}"')   # names from code, never input
            tables[table] = (cols, cur.fetchall())
    return version, tables


# ------------------------------------------------------------------------------------------------- lake
def ensure_database(spark) -> None:
    s = get_settings()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {R.REF_DATABASE} COMMENT 'NF-e auditor reference: RTC mirror (SCD2 by "
              f"table version), rate seed, rule set' LOCATION '{s.lake_uri(s.bucket_silver, 'nfe_ref')}/'")


def location(table: str) -> str:
    s = get_settings()
    return s.lake_uri(s.bucket_silver, "nfe_ref", table.split(".", 1)[1])


def overwrite(spark, table: str, rows: list[dict[str, Any]], ddl: str, comment: str) -> None:
    """The whole table in one commit. Small tables only: the SCD2 history of an RTC table, never items."""
    df = spark.createDataFrame(rows, ddl).coalesce(1)           # ~1.4 k rows at most: one file
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .option("path", location(table)).option("comment", comment).saveAsTable(table))


def replace_version(spark, table: str, rows: list[dict[str, Any]], ddl: str, version: str, comment: str) -> None:
    """The rows of one rule_set_version, replaced in one commit (a rerun after a crash writes the same rows)."""
    df = spark.createDataFrame(rows, ddl).coalesce(1)
    writer = df.write.format("delta").option("path", location(table)).option("comment", comment)
    if spark.catalog.tableExists(table):
        writer.mode("overwrite").option("replaceWhere", f"rule_set_version = '{version}'").saveAsTable(table)
    else:
        writer.mode("append").saveAsTable(table)


def read_rows(spark, table: str, where: str | None = None) -> list[dict[str, Any]]:
    if not spark.catalog.tableExists(table):
        return []
    df = spark.table(table)
    if where:
        df = df.where(where)
    return [r.asDict() for r in df.collect()]


def last_seq(spark) -> int | None:
    if not spark.catalog.tableExists(R.VERSION_TABLE):
        return None
    return spark.table(R.VERSION_TABLE).agg({"_rtc_seq": "max"}).first()[0]


# ------------------------------------------------------------------------------------------------- steps
def check_snapshot(task: TaskRun, version: dict, tables: dict, last: int | None) -> None:
    recorded = {k.lower(): int(v) for k, v in (version["row_counts"] or {}).items()}
    counts = {t: len(rows) for t, (_, rows) in tables.items()}
    missing = sorted(t for t, (cols, _) in tables.items() if not cols)
    diff = {t: (n, recorded.get(t)) for t, n in counts.items() if t not in missing and recorded.get(t) != n}
    task.check("nfe.ref_source_counts", not missing and not diff, observed=len(missing) + len(diff), threshold=0,
               message=f"ref_rtc = what carga {version['carga_id']} recorded, table by table", missing=missing,
               differ={t: {"rows": a, "recorded": b} for t, (a, b) in diff.items()})
    dup = {}
    for t, (_, rows) in tables.items():
        key = R.RTC_TABLES[t]
        keys = [r[key] for r in rows]
        bad = len(keys) - len({k for k in keys if k is not None})
        if bad:
            dup[t] = bad
    task.check("nfe.ref_key_unique", not dup, observed=sum(dup.values()), threshold=0,
               message="the source id of every mirrored row is present and unique", tables=dup)
    seq = int(version["carga_id"])
    task.check("nfe.ref_version_order", last is None or seq >= last, observed=seq, threshold=last,
               message=f"carga {seq} is not older than the last mirrored version {last}")


def mirror_version(task: TaskRun, spark, version: dict, tables: dict, now: dt.datetime,
                   only: set[str] | None = None) -> dict[str, dict[str, int]]:
    """Every table of a new version, or `only` the tables added to the mirror after this version was mirrored (their
    rows start at the current `_rtc_seq`: first mirrored there)."""
    seq, sha, run_id = int(version["carga_id"]), version["sha"], task.ctx.run_id
    changes: dict[str, dict[str, int]] = {}
    for table, (cols, rows) in tables.items():
        if only is not None and table not in only:
            continue
        key, data_cols = R.RTC_TABLES[table], [c for c, _ in cols]
        name = R.delta_table(table)
        history = read_rows(spark, name, f"_valid_from_seq < {seq}")    # a crashed attempt of `seq` is redone
        history = [{**h, "_valid_to_seq": None, "_closed_reason": None}
                   if h["_valid_to_seq"] is not None and h["_valid_to_seq"] >= seq else h for h in history]
        res = R.apply_snapshot(history, rows, key=key, data_cols=data_cols, seq=seq, sha=sha, run_id=run_id, now=now)
        overwrite(spark, name, res.rows, R.spark_schema_ddl(cols),
                  f"RTC {table.upper()} mirrored from ref_rtc, SCD2 by table version (_rtc_seq)")
        changes[table] = {"new": res.new, "changed": res.changed, "closed_absent": res.closed_absent,
                          "unchanged": res.unchanged}
        log_event(task.log, "ref_table_synced", f"{name}: v{seq} {res.new} new, {res.changed} changed, "
                  f"{res.closed_absent} absent, {res.unchanged} unchanged", table=name, rtc_seq=seq, **changes[table])
    return changes


def parity(task: TaskRun, spark, tables: dict) -> dict[str, str]:
    digests, differ = {}, {}
    for table, (cols, rows) in tables.items():
        key, data_cols = R.RTC_TABLES[table], [c for c, _ in cols]
        source = R.table_digest(rows, key, data_cols)
        mirror = R.table_digest(read_rows(spark, R.delta_table(table), "_valid_to_seq IS NULL"), key, data_cols)
        digests[table] = source
        if source != mirror:
            differ[table] = {"source": source[:12], "mirror": mirror[:12]}
    task.check("nfe.ref_parity", not differ, observed=len(differ), threshold=0,
               message="current Delta mirror = ref_rtc (content digest per table)", tables=differ)
    return digests


def check_ncm_prefixes(task: TaskRun, spark) -> None:
    from pyspark.sql import functions as F

    bad = 0
    for table, col in (("ncm_aplicavel", "ncma_ncm_cd"), ("excecao_ncm_aplicavel", "encm_ncm_cd")):
        bad += (spark.table(R.delta_table(table)).where(F.col("_valid_to_seq").isNull())
                .where(~F.coalesce(F.col(col).rlike(NCM_PREFIX), F.lit(False))).count())
    task.check("nfe.ref_ncm_prefix", bad == 0, observed=bad, threshold=0,
               message="NCM codes of the lists are 2 to 8 digits (prefix match in rule B01)")


def sync_rate_seed(task: TaskRun, spark, rule_set: dict) -> int:
    spark.sql(R.rate_seed_sql(rule_set))
    rows = spark.table(R.RATE_SEED_VIEW).where("_valid_to_seq IS NULL").collect()
    orphan = [f"{r['tax']} {r['valid_from']}" for r in rows if r["provision"] is None]
    task.check("nfe.rate_seed_provision", not orphan, observed=len(orphan), threshold=0,
               message="every current reference rate has its LC 214 provision (catalog rate_provisions)",
               rates=orphan)
    log_event(task.log, "rate_seed", f"{R.RATE_SEED_VIEW}: {len(rows)} current rates",
              rates=[f"{r['tax']}={r['rate']} {r['valid_from']}..{r['valid_to']}" for r in rows])
    return len(rows)


def sync_rule_set(task: TaskRun, spark, rule_set: dict, now: dt.datetime) -> bool:
    """True when a new rule_set_version was written."""
    cat = rule_set["catalog"]
    version, sha = cat["rule_set_version"], R.rule_set_sha(rule_set)
    lock = R.read_lock()
    task.check("nfe.rule_set_unlocked", lock.get(version) == sha, observed=None, threshold=None,
               message=f"rule set {version}: rule_set.lock.json pins its content (sha {sha[:12]})",
               locked=(lock.get(version) or "")[:12])
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", str(version)):
        raise ValueError(f"rule_set_version {version!r} is not semantic (major.minor.patch)")
    present = read_rows(spark, R.RULE_SET_TABLE, f"rule_set_version = '{version}'")
    if present:
        same = present[0]["rule_set_sha"] == sha
        task.check("nfe.rule_set_unbumped", same, observed=None, threshold=None,
                   message=f"rule set {version} in the lake = the repository content (else bump the version)",
                   lake=present[0]["rule_set_sha"][:12], repo=sha[:12])
        return False
    run_id = task.ctx.run_id
    replace_version(spark, R.RULE_CATALOG_TABLE, R.catalog_rows(rule_set, sha, run_id, now), R.CATALOG_DDL, version,
                    "NF-e auditor rules, one row per rule x rule_set_version (catalog.yml, ADR 0014)")
    replace_version(spark, R.CFOP_SEED_TABLE, R.cfop_seed_rows(rule_set, sha, run_id, now), R.CFOP_SEED_DDL,
                    version, "CFOP groups of rule F01 x rule_set_version (cfop_cst.yml, ADR 0014 §7)")
    row = {"rule_set_version": version, "rule_set_sha": sha, "catalog_status": cat.get("status"),
           "rules": len(cat["rules"]), "law_version": (cat.get("law") or {}).get("law_version"),
           "nt_versions": sorted((cat.get("nt") or {}).get("versions", {})), "promoted": False,
           "promoted_at": None, "promoted_by_run": None, "_run_id": run_id, "_loaded_at": now}
    df = spark.createDataFrame([row], R.RULE_SET_DDL)
    (df.write.format("delta").mode("append").option("path", location(R.RULE_SET_TABLE))
       .option("comment", "rule sets (catalog + seeds) by version and content sha; promoted by the auditor gate")
       .saveAsTable(R.RULE_SET_TABLE))
    log_event(task.log, "rule_set_loaded", f"rule set {version} ({len(cat['rules'])} rules, sha {sha[:12]}) loaded",
              rule_set_version=version, rule_set_sha=sha, rules=len(cat["rules"]))
    return True


def run_sync(task: TaskRun, spark, conn=None, *, source: tuple | None = None, rule_set: dict | None = None,
             now: dt.datetime | None = None) -> dict:
    """`source` = (version, tables) as read_rtc returns them (tests); otherwise read from `conn`."""
    now = now or dt.datetime.now(dt.UTC)
    rule_set = rule_set or R.load_rule_set()
    version, tables = source if source is not None else read_rtc(conn)
    ensure_database(spark)
    last = last_seq(spark)
    check_snapshot(task, version, tables, last)
    seq = int(version["carga_id"])

    new_version = last is None or seq > last
    changes: dict[str, dict[str, int]] = {}
    added: list[str] = []
    if new_version:
        changes = mirror_version(task, spark, version, tables, now)
    else:                       # a table joined RTC_TABLES after this version was mirrored (3c: CST -> tax)
        added = sorted(t for t in tables if not spark.catalog.tableExists(R.delta_table(t)))
        if added:
            changes = mirror_version(task, spark, version, tables, now, only=set(added))
            log_event(task.log, "ref_tables_added", f"tables added to the mirror at v{seq}: {added}",
                      rtc_seq=seq, tables=added)
    digests = parity(task, spark, tables)
    if new_version:
        flat = {f"{t}.{k}": v for t, c in changes.items() for k, v in c.items()}
        row = {"_rtc_seq": seq, "_rtc_sha": version["sha"], "contract_version": int(version["contract_version"]),
               "release": version["release"], "database_version": version["database_version"],
               "loaded_at": version["loaded_at"], "synced_at": now,
               "row_counts": {t: len(rows) for t, (_, rows) in tables.items()}, "changes": flat,
               "digests": digests, "_run_id": task.ctx.run_id}
        (spark.createDataFrame([row], R.VERSION_DDL).write.format("delta").mode("append")
         .option("path", location(R.VERSION_TABLE))
         .option("comment", "RTC table versions mirrored into nfe_ref (one row per _rtc_seq, written last)")
         .saveAsTable(R.VERSION_TABLE))
    check_ncm_prefixes(task, spark)
    rates = sync_rate_seed(task, spark, rule_set)
    new_rule_set = sync_rule_set(task, spark, rule_set, now)

    touched = sum(c["new"] + c["changed"] + c["closed_absent"] for c in changes.values())
    task.set(rows_in=sum(len(rows) for _, rows in tables.values()), rows_out=touched)
    task.metric(rtc_seq=seq, rtc_new_version=int(new_version), rtc_rows_touched=touched, rate_seed_rows=rates,
                rule_set_new=int(new_rule_set))
    if new_version or new_rule_set or added:
        for name in [R.delta_table(t) for t in R.RTC_TABLES] + [R.VERSION_TABLE, R.RULE_SET_TABLE,
                                                                R.RULE_CATALOG_TABLE, R.CFOP_SEED_TABLE]:
            if spark.catalog.tableExists(name):
                record_table_stats(task, spark, name, "silver", count_rows=True)
    log_event(task.log, "ref_sync", f"RTC v{seq} ({version['sha'][:12]}): "
              + (f"mirrored, {touched} rows touched" if new_version else "already mirrored")
              + f"; rule set {rule_set['catalog']['rule_set_version']}: " + ("loaded" if new_rule_set else "present"),
              rtc_seq=seq, new_version=new_version, rows_touched=touched, new_rule_set=new_rule_set)
    if not new_version and not new_rule_set and not added:
        raise TaskSkipped(f"RTC v{seq} and rule set {rule_set['catalog']['rule_set_version']} already in nfe_ref "
                          "(parity checked)")
    return {"rtc_seq": seq, "new_version": new_version, "changes": changes, "new_rule_set": new_rule_set,
            "tables_added": added}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.pg import connect

        with connect() as conn, spark_session(TASK_ID, master=args.master, conf=SPARK_CONF) as spark:
            run_sync(task, spark, conn)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="silver", params={"master": args.master})


if __name__ == "__main__":
    sys.exit(main())
