"""Generic SCD Type 2 on Delta Lake with a single MERGE per month (Spark SQL), plus Type 1 columns and rollback.

Table layout (one row per VERSION of a natural key):
    <key cols> <tracked cols> <type-1 cols>
    _key          string   natural key as one string (key cols joined by '|'): the MERGE join column
    row_hash      bigint   xxhash64 of the tracked cols  -> a different hash = a new version
    t1_hash       bigint   xxhash64 of the type-1 cols   -> a different hash = overwrite in place, no new version
    valid_from    int      first reference month (YYYYMM) of this version
    valid_to      int      last reference month of this version; NULL while current
    is_current    boolean
    change_type   string   NEW (first time the key is seen) | CHANGED (a tracked attribute changed)
    closed_reason string   CHANGED | ABSENT (the key disappeared from the source) ; NULL while current
    _run_id, _updated_at   lineage

One month M is applied with ONE atomic MERGE (the classic "staged union" pattern):
    staged = every source row with merge_key = _key          -> matches the current version of its key
           + changed rows again with merge_key = NULL       -> never matches -> inserted as the new version
    MERGE ... ON t._key = s.merge_key AND t.is_current
      WHEN MATCHED AND hash differs            -> close the current version (valid_to = M-1)
      WHEN MATCHED AND only type-1 hash differs-> update type-1 columns in place
      WHEN NOT MATCHED                         -> insert (new key, or new version of a changed key)
      WHEN NOT MATCHED BY SOURCE AND current   -> close: the key is absent from month M

Rules the caller must respect (enforced by rfb04_silver with ctrl watermarks):
* months are applied in order; the source has exactly one row per key (dedup BEFORE apply);
* call prepare_month(M) before apply_month(M): it undoes M when the table already holds it (a re-run of the LAST month)
  or when an earlier attempt of M died half way. rollback(M) deletes the versions born in M and re-opens the versions
  M closed. Type-1 overwrites made by M are not reverted (type 1 keeps no history, by definition).

Crash safety: the MERGE is atomic, but applying or undoing a month takes several Delta commits. The table property
`lambda.scd2.pending_month` = M is committed BEFORE the first change and cleared in the same commit that updates
`lambda.scd2.last_month`. Whatever the crash point, the next attempt sees the marker and undoes M completely; both
rollback statements are idempotent, so undoing again from any intermediate state is safe.

Scratch disk (ADR 0005 amendment, measured on the 2026-07 load): apply_month writes its inputs to small Delta tables
in a local staging folder (`stage_dir`) and runs the MERGE over them with source materialization off. Before, the
source was cached by Spark (`persist`) and copied AGAIN by Delta (`mergeMaterializedSource`, uncompressed, DISK_ONLY):
30 GiB of the 82 GiB of scratch used by estabelecimentos. The changed rows come from a join on (_key, row_hash) only,
so the full rows are never shuffled to find them.

Deletion vectors (ADR 0011): the history tables have `delta.enableDeletionVectors`, so the MERGE (and the rollback's
DELETE/UPDATE) rewrites only the rows it touches; the old copies are marked deleted in small DV files. rfb06
maintenance purges a data file once more than 5 % of its rows are marked (Delta's OPTIMIZE rule).
"""
from __future__ import annotations

import re
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pipelines.commons.refmonth import RefMonth

META_COLUMNS = [
    ("_key", "string"), ("row_hash", "bigint"), ("t1_hash", "bigint"), ("valid_from", "int"), ("valid_to", "int"),
    ("is_current", "boolean"), ("change_type", "string"), ("closed_reason", "string"), ("_run_id", "string"),
    ("_updated_at", "timestamp"),
]
_SAFE = re.compile(r"^[A-Za-z0-9_.:+\-]+$")
# ADR 0011: the monthly MERGE marks closed versions in deletion vectors and writes only new/changed rows, instead of
# rewriting every file of the table (all files hold some changed or absent key). Readers: Spark 4.1, DuckDB >= 1.5.
DELETION_VECTORS_PROP = "delta.enableDeletionVectors"
NULL_TOKEN = "\u0000"     # null-safe hashing: (NULL, 'a') and ('a', NULL) must not collide


@dataclass(frozen=True)
class Scd2Spec:
    table: str                              # e.g. rfb_silver.estabelecimento_hist
    location: str                           # e.g. s3a://silver/rfb/estabelecimento_hist
    key_cols: tuple[str, ...]
    tracked_cols: tuple[str, ...]
    type1_cols: tuple[str, ...] = field(default_factory=tuple)
    comment: str = ""

    @property
    def data_cols(self) -> tuple[str, ...]:
        return (*self.key_cols, *self.tracked_cols, *self.type1_cols)


def _lit(value: str) -> str:
    if not _SAFE.match(value):
        raise ValueError(f"unsafe value for a SQL literal: {value!r}")
    return f"'{value}'"


def hash_expr(cols: tuple[str, ...] | list[str]):
    """xxhash64 over the columns, null-safe and order-sensitive (each value is hashed separately by Spark)."""
    from pyspark.sql import functions as F

    if not cols:
        return F.lit(None).cast("bigint")
    return F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit(NULL_TOKEN)) for c in cols])


def key_expr(cols: tuple[str, ...] | list[str]):
    from pyspark.sql import functions as F

    return F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols])


def ensure_table(spark, spec: Scd2Spec, source_schema) -> None:
    by_name = {f.name: f for f in source_schema.fields}
    missing = [c for c in spec.data_cols if c not in by_name]
    if missing:
        raise KeyError(f"{spec.table}: source is missing columns {missing}")
    cols = [f"{c} {by_name[c].dataType.simpleString()}" for c in spec.data_cols]
    cols += [f"{c} {t}" for c, t in META_COLUMNS]
    comment = (spec.comment or f"SCD2 history of {spec.table}").replace("'", "")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {spec.table} ({', '.join(cols)}) USING DELTA
                  LOCATION '{spec.location}' COMMENT '{comment}'
                  TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', '{DELETION_VECTORS_PROP}' = 'true')""")
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {spec.table}").collect()}
    if props.get(DELETION_VECTORS_PROP) != "true":        # tables created before ADR 0011: one-time upgrade
        spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES ('{DELETION_VECTORS_PROP}' = 'true')")


def prepare_source(df, spec: Scd2Spec):
    extra = [c for c in df.columns if c not in spec.data_cols]
    if extra:
        raise KeyError(f"{spec.table}: source has columns outside the spec: {extra}")
    return (df.select(*spec.data_cols)
            .withColumn("_key", key_expr(spec.key_cols))
            .withColumn("row_hash", hash_expr(spec.tracked_cols))
            .withColumn("t1_hash", hash_expr(spec.type1_cols)))


LAST_MONTH_PROP = "lambda.scd2.last_month"       # the last month the table applied completely (self-describing)
PENDING_MONTH_PROP = "lambda.scd2.pending_month"  # month being applied or undone; empty = no change in progress


def month_props(spark, spec: Scd2Spec) -> tuple[int | None, int | None]:
    """(last month applied, month in progress) from the table properties."""
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {spec.table}").collect()}

    def month(name: str) -> int | None:
        value = props.get(name)
        return int(value) if value and value.isdigit() else None

    return month(LAST_MONTH_PROP), month(PENDING_MONTH_PROP)


def _mark_pending(spark, spec: Scd2Spec, ref: RefMonth) -> None:
    spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES ('{PENDING_MONTH_PROP}' = '{ref.yyyymm}')")


def _mark_done(spark, spec: Scd2Spec, last: int | None) -> None:
    """Record the last applied month and clear the marker in ONE commit."""
    spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES "
              f"('{LAST_MONTH_PROP}' = '{last or ''}', '{PENDING_MONTH_PROP}' = '')")


def month_state(spark, spec: Scd2Spec, ref: RefMonth) -> dict[str, Any]:
    """What the table already holds relative to month M (used to decide apply / re-apply / refuse)."""
    from pyspark.sql import functions as F

    row = (spark.table(spec.table)
           .agg(F.max("valid_from").alias("max_from"), F.min("valid_from").alias("min_from"),
                F.sum(F.when(F.col("valid_from") == ref.yyyymm, 1).otherwise(0)).alias("born_in_m"),
                F.sum(F.when(F.col("valid_to") == ref.prev().yyyymm, 1).otherwise(0)).alias("closed_by_m"),
                F.count("*").alias("rows"))
           .first())
    state = {k: row[k] for k in ("max_from", "min_from", "born_in_m", "closed_by_m", "rows")}
    state["last_month"], state["pending_month"] = month_props(spark, spec)
    return state


def prepare_month(spark, spec: Scd2Spec, ref: RefMonth, *, reapply: bool = False,
                  state: dict[str, Any] | None = None) -> dict[str, int] | None:
    """Make the table ready for apply_month(M): undo M if any trace of it is there. Returns the rollback counts, or
    None when there was nothing to undo. `reapply` = the caller knows M was applied (its watermark is DONE)."""
    state = state or month_state(spark, spec, ref)
    traces = (reapply or ref.yyyymm in (state["last_month"], state["pending_month"])
              or (state["born_in_m"] or 0) > 0 or (state["closed_by_m"] or 0) > 0)
    return rollback(spark, spec, ref, state=state) if traces else None


def rollback(spark, spec: Scd2Spec, ref: RefMonth, *, state: dict[str, Any] | None = None) -> dict[str, int]:
    """Undo month M, which must be the LAST month the table applied or the one left in progress by a crash (the table
    properties say so): a month without a single change leaves no trace in the rows, so the data alone cannot prove
    that M is the latest."""
    state = state or month_state(spark, spec, ref)
    applied, pending = state["last_month"], state["pending_month"]
    if pending not in (None, ref.yyyymm):
        raise RuntimeError(f"{spec.table}: month {pending} was interrupted, re-run it first (asked to undo {ref})")
    if pending is None and applied not in (None, ref.yyyymm):
        raise RuntimeError(f"{spec.table}: can only roll back its last applied month {applied}, not {ref}")
    if applied is not None and applied > ref.yyyymm:
        raise RuntimeError(f"{spec.table}: {applied} is already applied, cannot undo the older month {ref}")
    _mark_pending(spark, spec, ref)
    spark.sql(f"DELETE FROM {spec.table} WHERE valid_from = {ref.yyyymm}")
    spark.sql(f"""UPDATE {spec.table} SET valid_to = NULL, is_current = true, closed_reason = NULL
                  WHERE valid_to = {ref.prev().yyyymm}""")
    # an interrupted M never reached last_month, which still holds the real previous month: keep it
    if applied == ref.yyyymm:
        has_older = state["min_from"] is not None and state["min_from"] < ref.yyyymm
        applied = ref.prev().yyyymm if has_older else None
    _mark_done(spark, spec, applied)
    return {"deleted_versions": int(state["born_in_m"] or 0), "reopened_versions": int(state["closed_by_m"] or 0)}


# Changed keys up to this count are broadcast to pick their full rows (no shuffle of the source); above it, a regular
# semi join. 2 M keys of ~20 bytes are ~150 MB on the 4 GiB driver.
BROADCAST_MAX_KEYS = 2_000_000
MATERIALIZE_SOURCE_CONF = "spark.databricks.delta.merge.materializeSource"


@contextmanager
def _session_conf(spark, values: dict[str, str]):
    """Set session confs for one block and restore the previous values (unset when there was none)."""
    old = {k: spark.conf.get(k, None) for k in values}
    for k, v in values.items():
        spark.conf.set(k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)


def _write_stage(df, path: Path) -> None:
    # local Delta table, no optimized-write shuffle: it is read once or twice and deleted
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .option("optimizeWrite", "false").save(path.as_uri())


def _read_stage(spark, path: Path):
    return spark.read.format("delta").load(path.as_uri())


def apply_month(spark, spec: Scd2Spec, source_df, ref: RefMonth, run_id: str, *,
                stage_dir: str | Path | None = None) -> dict[str, int]:
    """Apply month M. `source_df` holds exactly one row per natural key with the spec's data columns.

    `stage_dir` is a LOCAL folder for the staged inputs (the cluster runs on this host); a temporary folder when None.
    The subfolders written here are removed when the call ends, success or not."""
    from pyspark.sql import functions as F

    m, prev, run = ref.yyyymm, ref.prev().yyyymm, _lit(run_id)
    applied, pending = month_props(spark, spec)
    if pending is not None:
        raise RuntimeError(f"{spec.table}: month {pending} was interrupted, call prepare_month({pending}) first")
    if applied is not None and applied >= m:
        raise RuntimeError(f"{spec.table}: {applied} is already applied, cannot apply {ref} on top of it")
    own_dir = stage_dir is None
    root = Path(tempfile.mkdtemp(prefix="scd2-stage-")) if own_dir else Path(stage_dir)
    paths = {name: root / f"{spec.table.replace('.', '__')}__{name}" for name in ("source", "changed_keys", "changed")}
    try:
        # 1. the source, with key and hashes, as an immutable Delta snapshot: every later step reads the same rows
        _write_stage(prepare_source(source_df, spec), paths["source"])
        src = _read_stage(spark, paths["source"])
        source_count = src.count()

        # 2. keys whose tracked hash changed: a join of two narrow columns, not of the full rows
        current = spark.table(spec.table).where("is_current").select("_key", F.col("row_hash").alias("_cur_hash"))
        _write_stage(src.select("_key", "row_hash").join(current, "_key", "inner")
                     .where(F.col("row_hash") != F.col("_cur_hash")).select("_key"), paths["changed_keys"])
        keys = _read_stage(spark, paths["changed_keys"])
        changed_count = keys.count()
        _write_stage(src.join(F.broadcast(keys) if changed_count <= BROADCAST_MAX_KEYS else keys, "_key", "left_semi"),
                     paths["changed"])
        changed = _read_stage(spark, paths["changed"])

        staged = (src.withColumn("merge_key", F.col("_key")).withColumn("change_type", F.lit("NEW"))
                  .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))
                               .withColumn("change_type", F.lit("CHANGED")))
                  .withColumn("_run_id", F.lit(run_id)))
        staged.createOrReplaceTempView("_scd2_staged")

        insert_cols = [*spec.data_cols, "_key", "row_hash", "t1_hash", "valid_from", "valid_to", "is_current",
                       "change_type", "closed_reason", "_run_id", "_updated_at"]
        insert_vals = [*(f"s.{c}" for c in spec.data_cols), "s._key", "s.row_hash", "s.t1_hash", str(m), "NULL",
                       "true", "s.change_type", "NULL", "s._run_id", "current_timestamp()"]
        type1_clause = ""
        if spec.type1_cols:
            sets = ", ".join(f"t.{c} = s.{c}" for c in spec.type1_cols)
            type1_clause = (f"WHEN MATCHED AND t.row_hash = s.row_hash AND NOT (t.t1_hash <=> s.t1_hash) THEN "
                            f"UPDATE SET {sets}, t.t1_hash = s.t1_hash, t._run_id = s._run_id, "
                            f"t._updated_at = current_timestamp()")
        _mark_pending(spark, spec, ref)
        before = _version(spark, spec.table)
        # The source is two Delta snapshots written above and read twice by the MERGE: deterministic, so Delta's own
        # copy of it is pure waste. Its 'auto' mode does not see that for DataFrame reads (measured: it copies).
        with _session_conf(spark, {MATERIALIZE_SOURCE_CONF: "none"}):
            spark.sql(f"""
                MERGE INTO {spec.table} AS t
                USING _scd2_staged AS s
                ON t._key = s.merge_key AND t.is_current = true
                WHEN MATCHED AND t.row_hash <> s.row_hash THEN
                  UPDATE SET t.valid_to = {prev}, t.is_current = false, t.closed_reason = 'CHANGED',
                             t._run_id = s._run_id, t._updated_at = current_timestamp()
                {type1_clause}
                WHEN NOT MATCHED THEN
                  INSERT ({', '.join(insert_cols)}) VALUES ({', '.join(insert_vals)})
                WHEN NOT MATCHED BY SOURCE AND t.is_current = true THEN
                  UPDATE SET t.valid_to = {prev}, t.is_current = false, t.closed_reason = 'ABSENT',
                             t._run_id = {run}, t._updated_at = current_timestamp()
            """)
        metrics = merge_metrics(spark, spec.table, before=before)
        _mark_done(spark, spec, m)
        inserted = metrics.get("numTargetRowsInserted", 0)
        absent = metrics.get("numTargetRowsNotMatchedBySourceUpdated", 0)
        matched_updated = metrics.get("numTargetRowsMatchedUpdated", 0)
        return {
            "source_rows": source_count, "new_keys": inserted - changed_count, "changed_keys": changed_count,
            "absent_keys": absent, "type1_updates": max(matched_updated - changed_count, 0),
            "unchanged_keys": source_count - (inserted - changed_count) - changed_count
                              - max(matched_updated - changed_count, 0),
            "rows_inserted": inserted, "rows_updated": matched_updated + absent,
        }
    finally:
        spark.catalog.dropTempView("_scd2_staged")
        for path in paths.values():
            shutil.rmtree(path, ignore_errors=True)
        if own_dir:
            shutil.rmtree(root, ignore_errors=True)


def _version(spark, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])


def merge_metrics(spark, table: str, *, before: int | None = None) -> dict[str, int]:
    """Metrics of the MERGE just run. `before` = table version before it: with deletion vectors a MERGE that changes
    no row commits nothing (the table is still at `before`), which means zero rows, not an error."""
    row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("version", "operation", "operationMetrics").first()
    if before is not None and int(row["version"]) == before:
        return {}
    if row["operation"] != "MERGE":
        raise RuntimeError(f"{table}: expected the last commit to be MERGE, found {row['operation']}")
    return {k: int(v) for k, v in (row["operationMetrics"] or {}).items() if str(v).lstrip("-").isdigit()}


def as_of(spark, table: str, ref: RefMonth):
    """The version of every key that was valid in month M (point-in-time view of an SCD2 table)."""
    m = ref.yyyymm
    return spark.table(table).where(f"valid_from <= {m} AND (valid_to IS NULL OR valid_to >= {m})")
