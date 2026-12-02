"""SparkSession factory: one place for the environment, app naming and session defaults.

Cluster-level config (master, Delta, Hive metastore, s3a, secrets) lives in $SPARK_CONF_DIR/spark-defaults.conf
(/etc/spark, mode 600), so code never carries credentials. Here we only set what is per-session.
"""
from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from pipelines.commons.settings import get_settings
from pipelines.commons.task import current_task

# ----------------------------------------------------------------------------------------- Delta file sizing
# One target for writers and for OPTIMIZE (ADR 0005): 256 MiB is what Databricks auto-tunes for tables < 2.56 TB.
DELTA_TARGET_FILE_MB = 256
# Optimized writes: one extra shuffle before the write so each task writes one bin -> right-sized files instead of one
# file per shuffle partition (2026-09: 96 files of ~55 MB per silver table, rewritten by OPTIMIZE right away). binSize
# counts shuffle bytes (lz4 rows), ~3x the zstd parquet on disk (15.6 GB shuffled -> 5.3 GB of estabelecimento_hist).
DELTA_OPTIMIZED_WRITES = {
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.optimizeWrite.binSize": str(3 * DELTA_TARGET_FILE_MB),     # MiB
}


def _prepare_env() -> None:
    s = get_settings()
    os.environ.setdefault("SPARK_HOME", s.spark_home)
    os.environ.setdefault("SPARK_CONF_DIR", s.spark_conf_dir)
    os.environ.setdefault("PYSPARK_PYTHON", s.pyspark_python)


def build_spark(app_name: str, master: str | None = None, conf: dict[str, Any] | None = None):
    _prepare_env()
    from pyspark.sql import SparkSession  # imported late: SPARK_HOME must be set first

    task = current_task()
    full_name = f"lambda-{app_name}" + (f"-{task.ctx.run_id}" if task else "")
    builder = SparkSession.builder.appName(full_name[:200])
    if master:
        builder = builder.master(master)
    # console progress bars ([Stage 3:>  (12 + 6) / 96]) are \r-redrawn lines: noise in Airflow task logs and Loki
    defaults = {"spark.sql.session.timeZone": "UTC", "spark.ui.showConsoleProgress": "false"}
    for k, v in {**defaults, **(conf or {})}.items():
        builder = builder.config(k, v)
    spark = builder.enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("LAMBDA_SPARK_LOG_LEVEL", "WARN"))
    if task is not None:
        app_id = spark.sparkContext.applicationId
        task.spark_app_id = app_id                       # audit.task_run keeps the last one ...
        apps = task.extra_metrics.get("spark_app_ids", [])
        task.metric(spark_master=spark.sparkContext.master,  # ... and the metrics every one (a task may use several)
                    spark_app_ids=[*apps, app_id] if app_id not in apps else apps)
    return spark


# Free space the Spark scratch disk must keep (system SSD: Postgres, Airflow). Below it, jobs are cancelled.
SCRATCH_RESERVE_GIB = 25


@contextmanager
def spark_session(app_name: str, master: str | None = None, conf: dict[str, Any] | None = None, *,
                  scratch_guard: bool = True) -> Iterator[Any]:
    """A SparkSession that is stopped at the end (its scratch files go with it), watched by the scratch guard."""
    from pipelines.commons.disk_guard import ScratchGuard

    spark = build_spark(app_name, master=master, conf=conf)
    try:
        if not scratch_guard:
            yield spark
            return
        reserve = float(get_settings().get("LAMBDA_SCRATCH_RESERVE_GIB", str(SCRATCH_RESERVE_GIB)))
        with ScratchGuard(spark, reserve, task=current_task()):
            yield spark
    finally:
        spark.stop()
