"""nfe00 - preflight: can the NF-e ingest run? (no Spark JVM, a few seconds)

    python -m pipelines.nfe.nfe00_preflight

Every probe goes to audit.health_check and the logs. BLOCK (pipelines/commons/dq.py): SeaweedFS S3 with the lake
buckets, the Spark master with a worker, the Hive metastore, the datalake and landing disks mounted, and the landing
disk above NFE_LANDING_FLOOR_GIB (custody is append-only: it cannot be allowed to fill the disk). WARN: scratch and
datalake free space, the observability stack. Also reports what waits in the inbox (complete batches, deliveries in
progress and the age of the oldest), so a run that will find nothing to do says so up front.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from pipelines.commons.health import free_probe, mount_probe, observability_probes, probe, record
from pipelines.commons.lake import spark_defaults
from pipelines.commons.settings import get_settings
from pipelines.commons.task import TaskRun, run_task
from pipelines.nfe.contract import CONTROL_FILE, PIPELINE, NfeLanding
from pipelines.rfb.rfb00_preflight import metastore_probe, s3_probe, spark_probe

TASK_ID = "nfe00_preflight"
LANDING_FLOOR_GIB_DEFAULT = 10.0
FREE_FLOORS_GIB = {"scratch": 30, "datalake": 20}     # WARN only; the Spark scratch guard BLOCKs on its own


def inbox_probe(nl: NfeLanding) -> dict[str, Any]:
    complete, in_progress, oldest_h = 0, 0, 0.0
    if nl.inbox.is_dir():
        for d in nl.inbox.iterdir():
            if not d.is_dir():
                continue
            if (d / CONTROL_FILE).is_file():
                complete += 1
            else:
                in_progress += 1
                oldest_h = max(oldest_h, (time.time() - d.stat().st_mtime) / 3600)
    return {"inbox": str(nl.inbox), "complete": complete, "in_progress": in_progress,
            "oldest_in_progress_h": round(oldest_h, 2), "custody_batches": len(nl.custody_batches())}


def main(argv: list[str] | None = None) -> int:
    def body(task: TaskRun) -> None:
        s = get_settings()
        conf = spark_defaults()
        landing_path = Path(urlparse(s.landing_uri).path)
        floor = float(s.get("NFE_LANDING_FLOOR_GIB", str(LANDING_FLOOR_GIB_DEFAULT)))
        results: dict[str, str] = {}

        blocking = {
            "s3": lambda: s3_probe(conf),
            "spark_master": spark_probe,
            "metastore": lambda: metastore_probe(conf),
            "datalake_mounted": lambda: mount_probe(Path("/mnt/datalake")),
            "landing_mounted": lambda: mount_probe(landing_path),
        }
        verdict = {}
        for name, fn in blocking.items():
            ok, ms, detail = probe(fn)
            results[name] = record(task, name, ok, ms, detail)
            verdict[name] = (ok, detail)

        ok, ms, landing_free = probe(lambda: free_probe(landing_path, floor))
        if not verdict["landing_mounted"][0]:
            ok, landing_free = False, landing_free | {"reason": "landing not mounted: free space of another disk"}
        results["disk:landing"] = record(task, "disk:landing", ok, ms, landing_free)
        landing_ok = ok

        for disk, path in {"scratch": s.scratch_dir, "datalake": Path("/mnt/datalake")}.items():
            ok, ms, detail = probe(lambda p=path, d=disk: free_probe(p, FREE_FLOORS_GIB[d]))
            results[f"disk:{disk}"] = record(task, f"disk:{disk}", ok, ms, detail, warn_only=True)
            task.check("preflight.free_space", ok, observed=detail.get("free_gib"), threshold=FREE_FLOORS_GIB[disk],
                       message=f"{disk}: GiB free", disk=disk)

        ok, ms, inbox = probe(lambda: inbox_probe(NfeLanding.from_uri(s.landing_uri)))
        results["inbox"] = record(task, "inbox", ok, ms, inbox, warn_only=True)

        for name, fn in observability_probes().items():
            ok, ms, detail = probe(fn)
            results[name] = record(task, name, ok, ms, detail, warn_only=True)
            task.check("preflight.observability", ok, message=f"{name}: {'OK' if ok else detail}", component=name)

        task.metric(health=results, inbox=inbox)
        for name, (ok, detail) in verdict.items():
            task.check(f"preflight.{name}", ok, message=f"{name}: {'OK' if ok else detail}")
        task.check("preflight.nfe_landing_floor", landing_ok, observed=landing_free.get("free_gib"), threshold=floor,
                   message=f"landing: GiB free ({landing_free.get('mountpoint')})")

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="other", params={})


if __name__ == "__main__":
    sys.exit(main())
