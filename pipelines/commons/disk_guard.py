"""Scratch guard: cancel every Spark job before the Spark scratch disk fills up.

Spark writes shuffle files, spills and cached blocks to `spark.local.dir` (/srv/scratch/spark-tmp, on the system SSD
that also holds Postgres and Airflow). A full disk there breaks far more than the job, so a thread watches the free
space while a Spark application runs. Below the reserve it cancels all jobs; the task then fails with the BLOCK check
`spark.scratch_reserve`, and the application's scratch is deleted when the session stops.

The same check records the lowest free space seen (PASS rows in audit.dq_event), so every Spark task leaves a
measurement of how much scratch it needed. The 2026-07 RFB load took 82 GiB in one task (ADR 0005 amendment).
"""
from __future__ import annotations

import logging
import shutil
import tempfile
import threading
from pathlib import Path
from typing import Any

from pipelines.commons.logger import get_logger, log_event

GIB = 1024 ** 3
CHECK = "spark.scratch_reserve"
log = get_logger(__name__)


def scratch_dirs(spark) -> list[Path]:
    """The folders Spark writes its scratch to (spark.local.dir, comma separated; Spark's default is the temp dir)."""
    value = spark.sparkContext.getConf().get("spark.local.dir", tempfile.gettempdir())
    return [Path(p.strip()) for p in value.split(",") if p.strip()]


def free_bytes(paths: list[Path]) -> int:
    """Lowest free space among the folders (the first existing parent of each, so a missing folder still counts)."""
    out = []
    for p in paths:
        while not p.exists() and p != p.parent:
            p = p.parent
        out.append(shutil.disk_usage(p).free)
    return min(out)


class ScratchGuard:
    """Context manager around a Spark session's work. `task` (a TaskRun) records the check; None = log only.

    The thread polls every `interval_s`; at 6 cores Spark wrote ~0.5 GiB/s at most in 2026-07, so 5 s is ~3 GiB."""

    def __init__(self, spark, reserve_gib: float, *, task: Any = None, interval_s: float = 5.0,
                 paths: list[Path] | None = None, free=free_bytes):
        self.spark, self.task, self.interval_s = spark, task, interval_s
        self.reserve = int(reserve_gib * GIB)
        self.paths = scratch_dirs(spark) if paths is None else paths
        self._free = free
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.tripped = False
        self.start_free = self.min_free = 0

    # ------------------------------------------------------------------ watching
    def _poll(self) -> bool:
        free = self._free(self.paths)
        self.min_free = min(self.min_free, free)
        if free < self.reserve and not self.tripped:
            self.tripped = True
            log_event(log, "scratch_reserve_hit", f"Spark scratch {self._where()}: {free / GIB:.1f} GiB free < "
                      f"reserve {self.reserve / GIB:.0f} GiB: cancelling all Spark jobs", level=logging.ERROR,
                      free_gib=round(free / GIB, 1), reserve_gib=round(self.reserve / GIB, 1))
            try:
                self.spark.sparkContext.cancelAllJobs()
            except Exception as exc:  # noqa: BLE001 - the session may already be stopping
                log_event(log, "scratch_cancel_failed", f"cancelAllJobs failed: {exc}", level=logging.WARNING)
        return self.tripped

    def _run(self) -> None:
        while not self._stop.wait(self.interval_s):
            if self._poll():
                return

    def _where(self) -> str:
        return ", ".join(str(p) for p in self.paths)

    # ------------------------------------------------------------------ lifecycle
    def __enter__(self) -> ScratchGuard:
        self.start_free = self.min_free = self._free(self.paths)
        if self._poll():                                   # already below the reserve: do not start at all
            self._finish(None)
        self._thread = threading.Thread(target=self._run, name="scratch-guard", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2 * self.interval_s)
        if not self.tripped:
            self._poll()                                   # last sample: short jobs may never see the thread
        if self.tripped or exc_type is None:
            self._finish(exc)

    def _finish(self, exc: BaseException | None) -> None:
        """Record the check; when tripped, raise BlockingCheckFailed (from the cancelled job's error, if any)."""
        msg = (f"lowest free {self.min_free / GIB:.1f} GiB on {self._where()} (started with "
               f"{self.start_free / GIB:.1f}); reserve {self.reserve / GIB:.0f} GiB")
        if self.tripped:
            msg = "jobs cancelled to protect the disk: " + msg
        if self.task is None:
            if self.tripped:
                raise RuntimeError(msg) from exc
            return
        try:
            self.task.check(CHECK, not self.tripped, observed=round(self.min_free / GIB, 1),
                            threshold=round(self.reserve / GIB, 1), message=msg,
                            start_free_gib=round(self.start_free / GIB, 1), paths=self._where())
        except BaseException as block:
            raise block from exc
        self.task.metric(scratch_min_free_gib=min(round(self.min_free / GIB, 1),
                                                  self.task.extra_metrics.get("scratch_min_free_gib", float("inf"))))
