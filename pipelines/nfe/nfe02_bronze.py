"""nfe02 - custody -> Delta bronze `nfe_bronze.xml_raw`: one row per XML file, exactly as delivered (ADR 0012 §2).

    python -m pipelines.nfe.nfe02_bronze
    python -m pipelines.nfe.nfe02_bronze --master local[4]

Reads every batch whose custody check is done (ctrl.delivery_batch IN_CUSTODY or INCOMPLETE) with Spark's binaryFile
source (the same plan that would read an object store at state scale) and writes, per batch:
    _batch_id, file_name, _file_sha256 (computed by Spark from the bytes), bytes, doc_type (nfe | evento | unknown,
    from the root element), xml (the text; NULL when the bytes are not valid UTF-8), decode_error, _run_id,
    _ingested_at, partition _claim_month.
Nothing is parsed or dropped here: raw is evidence, a truncated XML is still a row (silver quarantines it).

Idempotent: `replaceWhere _claim_month = M AND _batch_id = B` (batch ids match a safe pattern, contract.py).
Checks, read back from the table after the write (BLOCK): one row per XML in custody, and every sha256 equal to the one
checked at custody (a file changed after the claim breaks the evidence). WARN: decode errors, unknown roots.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, datetime
from typing import Any

from pipelines.commons.ctrl import CtrlStore, DeltaCtrl
from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import DELTA_OPTIMIZED_WRITES, spark_session
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe.contract import (
    BRONZE_COLUMNS,
    BRONZE_DATABASE,
    BRONZE_TABLE,
    PIPELINE,
    XML_GLOB,
    valid_batch_id,
)

TASK_ID = "nfe02_bronze"
SPARK_CONF = {
    "spark.sql.parquet.compression.codec": "zstd",   # XML text compresses ~6x (design 0002 §8.1)
    "spark.sql.shuffle.partitions": "8",
    **DELTA_OPTIMIZED_WRITES,
}
# root element after an optional XML declaration: <nfeProc ...> / <NFe ...> (note), <procEventoNFe ...> (event)
NFE_ROOT = r"^\s*(<\?xml[^>]*\?>)?\s*<(nfeProc|NFe)[\s>]"
EVENT_ROOT = r"^\s*(<\?xml[^>]*\?>)?\s*<procEventoNFe[\s>]"


def ensure_table(spark) -> None:
    s = get_settings()
    cols = ", ".join(f"{c} {t}" for c, t in BRONZE_COLUMNS)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DATABASE} COMMENT 'NF-e delivered files, as delivered' "
              f"LOCATION '{s.lake_uri(s.bucket_bronze, 'nfe')}/'")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} ({cols}) USING DELTA
                  PARTITIONED BY (_claim_month) LOCATION '{s.lake_uri(s.bucket_bronze, 'nfe', 'xml_raw')}'
                  COMMENT 'NF-e: one row per XML file in custody (text as delivered + lineage), per delivery batch'""")


def read_batch(spark, path: str, bid: str, claim_month: int, run_id: str, started: datetime):
    from pyspark.sql import functions as F

    raw = (spark.read.format("binaryFile").option("pathGlobFilter", XML_GLOB).option("recursiveFileLookup", "false")
           .load(path))
    text = F.col("content").cast("string")
    head = F.substring(text, 1, 512)
    valid = F.is_valid_utf8(text)
    return raw.select(
        F.lit(bid).alias("_batch_id"),
        F.element_at(F.split(F.col("path"), "/"), -1).alias("file_name"),
        F.sha2(F.col("content"), 256).alias("_file_sha256"),
        F.col("length").cast("bigint").alias("bytes"),
        F.when(~valid, F.lit("unknown")).when(head.rlike(NFE_ROOT), F.lit("nfe"))
         .when(head.rlike(EVENT_ROOT), F.lit("evento")).otherwise(F.lit("unknown")).alias("doc_type"),
        F.when(valid, text).alias("xml"),
        (~valid).alias("decode_error"),
        F.lit(run_id).alias("_run_id"),
        F.lit(started).cast("timestamp").alias("_ingested_at"),
        F.lit(claim_month).cast("int").alias("_claim_month"),
    )


def load_batch(task: TaskRun, spark, ctrl: CtrlStore, batch: dict[str, Any]) -> dict[str, Any]:
    from pyspark.sql import functions as F

    bid, month = batch["batch_id"], int(batch["claim_month"])
    if not valid_batch_id(bid):                       # never interpolate anything else into the predicate
        raise ValueError(f"unsafe batch_id {bid!r}")
    custody = {f["file_name"]: f for f in ctrl.delivery_files(PIPELINE, bid) if f["status"] != "MISSING"}
    started = datetime.now(UTC)
    t0 = time.monotonic()
    path = "file://" + batch["custody_path"]
    df = read_batch(spark, path, bid, month, task.ctx.run_id, started)
    (df.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"_claim_month = {month} AND _batch_id = '{bid}'")
     .saveAsTable(BRONZE_TABLE))
    write_s = time.monotonic() - t0

    # read back what was written (no xml column: cheap) and compare with the custody check
    written = (spark.table(BRONZE_TABLE).where((F.col("_claim_month") == month) & (F.col("_batch_id") == bid))
               .select("file_name", "_file_sha256", "bytes", "doc_type", "decode_error").collect())
    rows = len(written)
    mismatched = [r["file_name"] for r in written
                  if r["file_name"] not in custody or custody[r["file_name"]]["sha256"] != r["_file_sha256"]]
    missing = sorted(set(custody) - {r["file_name"] for r in written})
    by_type: dict[str, int] = {}
    for r in written:
        by_type[r["doc_type"]] = by_type.get(r["doc_type"], 0) + 1
    decode_errors = sum(1 for r in written if r["decode_error"])
    total_bytes = sum(r["bytes"] for r in written)

    task.check("nfe.bronze_rows_match_custody", rows == len(custody), observed=rows, threshold=len(custody),
               message=f"{bid}: {rows} rows, {len(custody)} files in custody", batch_id=bid, missing=missing[:20])
    task.check("nfe.bronze_hash_match", not mismatched, observed=len(mismatched), threshold=0,
               message=f"{bid}: files whose bronze sha256 differs from the custody check", batch_id=bid,
               files=mismatched[:20])
    now = datetime.now(UTC)
    ctrl.upsert_batch({**batch, "rows_bronze": rows, "status": "BRONZE", "last_run_id": task.ctx.run_id,
                       "updated_at": now})
    log_event(task.log, "batch_bronze", f"{bid}: {rows} rows ({by_type}), {total_bytes / 1024 ** 2:.1f} MiB in "
              f"{write_s:.1f}s", batch_id=bid, rows=rows, doc_types=by_type, decode_errors=decode_errors,
              bytes=total_bytes, seconds=round(write_s, 3))
    return {"rows": rows, "bytes": total_bytes, "decode_errors": decode_errors, "unknown": by_type.get("unknown", 0),
            "doc_types": by_type}


def run_bronze(task: TaskRun, spark, ctrl: CtrlStore) -> dict[str, Any]:
    batches = ctrl.batches(PIPELINE, {"IN_CUSTODY", "INCOMPLETE"})
    if not batches:
        raise TaskSkipped("no batch waiting for bronze")
    ensure_table(spark)
    totals = {"rows": 0, "bytes": 0, "decode_errors": 0, "unknown": 0}
    doc_types: dict[str, int] = {}
    for b in batches:
        r = load_batch(task, spark, ctrl, b)
        for k in totals:
            totals[k] += r[k]
        for k, v in r["doc_types"].items():
            doc_types[k] = doc_types.get(k, 0) + v
    task.set(rows_out=totals["rows"], bytes_in=totals["bytes"], files_total=totals["rows"])
    task.metric(batches=len(batches), doc_types=doc_types, decode_errors=totals["decode_errors"])
    task.check("nfe.bronze_decode_errors", totals["decode_errors"] == 0, observed=totals["decode_errors"],
               threshold=0, message="files that are not valid UTF-8 (xml NULL, kept as evidence)")
    task.check("nfe.bronze_unknown_doc_type", totals["unknown"] == 0, observed=totals["unknown"], threshold=0,
               message="files whose root is neither nfeProc/NFe nor procEventoNFe")
    record_table_stats(task, spark, BRONZE_TABLE, "bronze", count_rows=True)
    return {**totals, "batches": len(batches), "doc_types": doc_types}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        s = get_settings()
        with spark_session(TASK_ID, master=args.master, conf=SPARK_CONF) as spark:
            run_bronze(task, spark, DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure())

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="bronze", params={"master": args.master})


if __name__ == "__main__":
    sys.exit(main())
