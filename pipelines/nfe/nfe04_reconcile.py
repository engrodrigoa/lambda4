"""nfe04 - reconcile each delivery batch end to end, then check the project's storage budget (ADR 0012 §4, §6).

    python -m pipelines.nfe.nfe04_reconcile

Per batch in BRONZE (milestone 1: bronze is the last layer; silver joins the chain in milestone 2), counts re-read
from the tables, not taken from the earlier tasks' own counters:
    files in custody (ctrl.delivery_file, latest check, not MISSING) == rows in nfe_bronze.xml_raw == rows_bronze
BLOCK `nfe.reconcile_counts` when they differ; the batches that agree are still marked RECONCILED first.
A batch whose delivery was incomplete is RECONCILED too (its rows are what arrived) and keeps the reason in
`last_error`: delivery_file says which files, and reports flag it as "não conferido".

Then: BLOCK `nfe.delivery_rejected` when this run rejected a batch (control file unreadable; nfe01 moved it aside so
the other batches could load first), and WARN `nfe.storage_budget` when landing (`<LANDING_URI>/nfe`) + the NF-e Delta
tables (DESCRIBE DETAIL of every table in the nfe_* databases: current version only, files kept by VACUUM for 168 h
are not counted) exceed 80 % of NFE_STORAGE_BUDGET_GIB (D2: 20).
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pipelines.commons import metrics
from pipelines.commons.ctrl import CtrlStore, DeltaCtrl
from pipelines.commons.delta_stats import table_detail
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.task import TaskRun, run_task
from pipelines.nfe.contract import BRONZE_TABLE, PIPELINE, NfeLanding

TASK_ID = "nfe04_reconcile"
GIB = 1024 ** 3
BUDGET_GIB_DEFAULT = 20.0
BUDGET_WARN_SHARE = 0.80


def dir_bytes(root: Path) -> int:
    total = 0
    for dirpath, _, files in os.walk(root):
        for name in files:
            try:
                total += os.stat(os.path.join(dirpath, name)).st_size
            except OSError:
                pass
    return total


def delta_bytes(spark) -> dict[str, int]:
    out: dict[str, int] = {}
    for db in spark.catalog.listDatabases():
        if not db.name.startswith("nfe_"):
            continue
        for t in spark.catalog.listTables(db.name):
            if not t.isTemporary and t.tableType not in ("VIEW", "TEMPORARY"):   # listTables shows temp views
                out[f"{db.name}.{t.name}"] = table_detail(spark, f"{db.name}.{t.name}")["size_bytes"]
    return out


def bronze_counts(spark, batch_ids: list[str]) -> dict[str, int]:
    from pyspark.sql import functions as F

    if not batch_ids or not spark.catalog.tableExists(BRONZE_TABLE):
        return {}
    rows = (spark.table(BRONZE_TABLE).where(F.col("_batch_id").isin(batch_ids))
            .groupBy("_batch_id").count().collect())
    return {r["_batch_id"]: int(r["count"]) for r in rows}


def reconcile(task: TaskRun, ctrl: CtrlStore, counts: dict[str, int], batches: list[dict[str, Any]], *,
              now: datetime) -> dict[str, Any]:
    ok, bad = [], []
    for b in batches:
        bid = b["batch_id"]
        files = [f for f in ctrl.delivery_files(PIPELINE, bid) if f["status"] != "MISSING"]
        rows = counts.get(bid, 0)
        detail = {"batch_id": bid, "files_custody": len(files), "rows_table": rows, "rows_bronze": b["rows_bronze"],
                  "files_declared": b["files_declared"]}
        if len(files) == rows == (b["rows_bronze"] or 0):
            ctrl.upsert_batch({**b, "status": "RECONCILED", "last_run_id": task.ctx.run_id, "updated_at": now})
            ok.append(detail)
            log_event(task.log, "batch_reconciled", f"{bid}: custody {len(files)} = bronze {rows}"
                      + (f" (delivery incomplete: {b['last_error']})" if b.get("last_error") else ""), **detail)
        else:
            bad.append(detail)
    return {"reconciled": ok, "failed": bad}


def run_reconcile(task: TaskRun, spark, ctrl: CtrlStore, nl: NfeLanding, *, budget_gib: float,
                  now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(UTC)
    batches = ctrl.batches(PIPELINE, {"BRONZE"})
    counts = bronze_counts(spark, [b["batch_id"] for b in batches])
    result = reconcile(task, ctrl, counts, batches, now=now)
    rejected = [b["batch_id"] for b in ctrl.batches(PIPELINE, {"REJECTED"}) if b["last_run_id"] == task.ctx.run_id]

    landing = dir_bytes(nl.root)
    tables = delta_bytes(spark)
    total = landing + sum(tables.values())
    budget = budget_gib * GIB
    task.set(rows_in=sum(counts.values()))
    task.metric(batches_reconciled=len(result["reconciled"]), batches_failed=len(result["failed"]),
                batches_rejected_this_run=len(rejected), landing_bytes=landing, delta_bytes=tables,
                storage_bytes=total, storage_budget_bytes=int(budget))
    metrics.push_gauges(pipeline=PIPELINE, task_id=TASK_ID, values=[
        ("lambda_nfe_storage_bytes", "NF-e project storage by area (landing files, Delta tables)", float(landing),
         {"area": "landing"}),
        ("lambda_nfe_storage_bytes", "NF-e project storage by area (landing files, Delta tables)",
         float(sum(tables.values())), {"area": "delta"}),
        ("lambda_nfe_storage_budget_bytes", "NF-e storage budget (design 0002 D2)", float(budget), {}),
    ])
    log_event(task.log, "storage_budget", f"NF-e storage {total / GIB:.2f} GiB of {budget_gib:.0f} GiB "
              f"(landing {landing / GIB:.2f}, Delta {sum(tables.values()) / GIB:.2f})", landing_bytes=landing,
              delta_bytes=sum(tables.values()), budget_bytes=int(budget))

    task.check("nfe.storage_budget", total <= BUDGET_WARN_SHARE * budget, observed=round(total / GIB, 3),
               threshold=round(BUDGET_WARN_SHARE * budget_gib, 3), message="GiB used by the NF-e project")
    task.check("nfe.reconcile_counts", not result["failed"], observed=len(result["failed"]), threshold=0,
               message="custody files, bronze rows and the bronze task's count disagree", batches=result["failed"])
    task.check("nfe.delivery_rejected", not rejected, observed=len(rejected), threshold=0,
               message="control file unreadable: batch moved to rejected/, see ctrl.delivery_batch.last_error",
               batches=rejected)
    return {**result, "rejected": rejected, "storage_bytes": total}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.spark import spark_session

        s = get_settings()
        budget = float(s.get("NFE_STORAGE_BUDGET_GIB", str(BUDGET_GIB_DEFAULT)))
        with spark_session(TASK_ID, master=s.ctrl_spark_master, conf={"spark.sql.shuffle.partitions": "4"}) as spark:
            run_reconcile(task, spark, DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure(),
                          NfeLanding.from_uri(s.landing_uri), budget_gib=budget)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="other", params={})


if __name__ == "__main__":
    sys.exit(main())
