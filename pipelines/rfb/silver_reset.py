"""Rebuild an RFB SCD2 history from its first month: drop the `*_hist` table, delete its files and its watermarks.

    python -m pipelines.rfb.silver_reset --entity socios --confirm socio_hist

Then load the months again, oldest first, from RFB_START_MONTH (bronze keeps 3 months):

    python -m pipelines.rfb.rfb04_silver --ref-month 2026-07 --entity socios
    python -m pipelines.rfb.rfb04_silver --ref-month 2026-08 --entity socios

Use it when the history itself is wrong (a key rule changed, e.g. the socios PJ document in 2026-08), never for a
month that failed: a failed or re-run month is undone by rfb04 itself (rollback). Gold tables built from the history
(`fato_mudanca_cadastral`, `socio_atual`, ...) keep their old rows until their months are rebuilt.
The audit row (`silver_reset.<entity>`) records the versions, files and months that were removed.
"""
from __future__ import annotations

import argparse
import sys
from typing import Any

from pipelines.commons.ctrl import CtrlStore, DeltaCtrl
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import spark_session
from pipelines.commons.task import TaskRun, run_task
from pipelines.rfb.silver_model import MODELS

PIPELINE = "rfb"


def _delete_path(spark, location: str) -> bool:
    """Recursive delete through Hadoop's FileSystem (s3a:// in production, file:// in tests)."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(location)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(path) and fs.delete(path, True))


def reset_entity(spark, ctrl: CtrlStore, entity: str) -> dict[str, Any]:
    """Drop the history table of `entity`, delete its folder and forget its silver watermarks."""
    spec = MODELS[entity].spec()
    out: dict[str, Any] = {"table": spec.table, "location": spec.location, "versions": None, "files": None}
    if spark.catalog.tableExists(spec.table):
        detail = spark.sql(f"DESCRIBE DETAIL {spec.table}").first()
        out["files"] = detail["numFiles"]
        out["location"] = detail["location"] or spec.location
        out["versions"] = spark.table(spec.table).count()
        spark.sql(f"DROP TABLE {spec.table}")
    out["files_deleted"] = _delete_path(spark, out["location"])
    out["watermarks_deleted"] = ctrl.delete_watermarks(PIPELINE, f"silver.{entity}")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--entity", required=True, choices=sorted(MODELS), help="SCD2 entity to rebuild")
    parser.add_argument("--confirm", required=True, metavar="TABLE",
                        help="the history table name (e.g. socio_hist), typed to confirm the deletion")
    parser.add_argument("--master", default=None, help="Spark master (default: the cluster in spark-defaults)")
    args = parser.parse_args(argv)
    expected = MODELS[args.entity].table
    if args.confirm != expected:
        parser.error(f"--confirm must be {expected!r} for --entity {args.entity}")

    def body(task: TaskRun) -> None:
        s = get_settings()
        with spark_session(f"silver_reset-{args.entity}", master=args.master) as spark:
            out = reset_entity(spark, DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure(), args.entity)
        if out["versions"] is not None:                 # the table may already be gone (a re-run of the reset)
            task.add(rows_in=out["versions"], files_total=out["files"])
        task.metric(reset=out)
        log_event(task.log, "silver_reset", f"{args.entity}: dropped {out['table']} ({out['versions']} versions, "
                  f"{out['files']} files), watermarks {out['watermarks_deleted']} deleted; reload from "
                  f"RFB_START_MONTH", **out)

    return run_task(body, pipeline=PIPELINE, task_id=f"silver_reset.{args.entity}", layer="silver",
                    entity=args.entity, params={"entity": args.entity})


if __name__ == "__main__":
    sys.exit(main())
