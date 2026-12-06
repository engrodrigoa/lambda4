"""nfe01 - claim delivery batches from the inbox into custody and check them file by file (ADR 0012 §1, §4).

    python -m pipelines.nfe.nfe01_claim                 # control state in Delta (ctrl.delivery_batch / delivery_file)
    python -m pipelines.nfe.nfe01_claim --ctrl memory   # no Spark, nothing persisted (debug only)

1. Claim: every inbox folder whose `controle_lote.json` exists (the source writes it last) is moved with ONE rename
   to `custody/<claim month>/<batch_id>/`; from there on its files are never modified. A folder without the control
   file is a delivery in progress and is left alone (WARN `nfe.inbox_stalled` when it stays so for too long).
   * control file unreadable / outside the contract -> `rejected/` + status REJECTED (BLOCK at the end of the run,
     in nfe04, so the other batches still load);
   * a batch_id already claimed (the same delivery again) -> `rejected/<...>.redelivered-<time>/` + WARN, not reloaded.
2. Custody check: for every claimed batch not checked yet (also one claimed by a run that died before writing ctrl),
   sha256 of every XML against the control file (contract 2 lists name, bytes and sha256; contract 1 only counts):
   OK / MISSING / EXTRA / HASH_MISMATCH per file in ctrl.delivery_file; IN_CUSTODY or INCOMPLETE (WARN) per batch.

Exit 99 when the inbox had nothing complete and no claimed batch waited for its check.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from pipelines.commons.ctrl import CtrlStore, DeltaCtrl, InMemoryCtrl
from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe.contract import (
    CONTROL_FILE,
    LOTE_RE,
    PIPELINE,
    ControlFile,
    ControlFileError,
    NfeLanding,
    batch_id,
    parse_control,
    sha256_file,
    xml_files,
)

TASK_ID = "nfe01_claim"
LOCAL_TZ = ZoneInfo("America/Sao_Paulo")
STALL_HOURS_DEFAULT = 6.0


def _now() -> datetime:
    return datetime.now(UTC)


def _decimal(value: Any) -> Decimal | None:
    try:
        return Decimal(str(value)) if value is not None else None
    except InvalidOperation:
        return None


def _base_row(bid: str, cf: ControlFile | None, claim_month: int, path: Path, now: datetime, run_id: str,
              lote: str | None = None) -> dict[str, Any]:
    return {"pipeline": PIPELINE, "batch_id": bid, "lote": cf.lote if cf else lote, "claim_month": claim_month,
            "contract": cf.contract if cf else None, "files_declared": cf.files_declared if cf else None,
            "files_found": None, "notes_declared": cf.notes_declared if cf else None,
            "vnf_declared": _decimal(cf.vnf_declared) if cf else None, "bytes": None, "rows_bronze": None,
            "status": "CLAIMED", "attempts": 1, "custody_path": str(path), "claimed_at": now, "last_run_id": run_id,
            "last_error": None, "updated_at": now}


# ------------------------------------------------------------------------------------------------- claim
def claim_inbox(task: TaskRun, ctrl: CtrlStore, nl: NfeLanding, *, now: datetime) -> dict[str, Any]:
    """Move every complete inbox folder to custody (or rejected). Returns what happened, for the checks."""
    claim_month = int(now.astimezone(LOCAL_TZ).strftime("%Y%m"))
    stamp = now.astimezone(LOCAL_TZ).strftime("%Y%m%dT%H%M%S")
    run_id = task.ctx.run_id
    out: dict[str, Any] = {"claimed": [], "rejected": [], "redelivered": [], "in_progress": [], "oldest_h": 0.0}
    if not nl.inbox.is_dir():
        return out
    for folder in sorted(p for p in nl.inbox.iterdir() if p.is_dir()):
        control = folder / CONTROL_FILE
        if not control.is_file():
            age_h = (time.time() - folder.stat().st_mtime) / 3600
            out["in_progress"].append(folder.name)
            out["oldest_h"] = max(out["oldest_h"], age_h)
            continue
        raw = control.read_bytes()
        try:
            cf = parse_control(raw)
        except ControlFileError as exc:
            safe = folder.name if LOTE_RE.match(folder.name) else "invalid"
            name = f"{safe}__{hashlib.sha256(raw).hexdigest()[:12]}"
            dest = nl.rejected(claim_month, name)
            if dest.exists():
                dest = dest.with_name(f"{name}.{stamp}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            os.rename(folder, dest)
            row = _base_row(name, None, claim_month, dest, now, run_id, lote=folder.name[:64])
            ctrl.upsert_batch({**row, "status": "REJECTED", "last_error": str(exc)[:1000]})
            out["rejected"].append(name)
            log_event(task.log, "batch_rejected", f"{folder.name}: control file refused ({exc}) -> {dest}",
                      level=40, batch_id=name, reason=str(exc)[:500], path=str(dest))
            continue
        bid = batch_id(cf.lote, raw)
        if ctrl.get_batch(PIPELINE, bid) is not None or any(b == bid for _, b, _ in nl.custody_batches()):
            dest = nl.rejected(claim_month, f"{bid}.redelivered-{stamp}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            os.rename(folder, dest)
            out["redelivered"].append(bid)
            log_event(task.log, "batch_redelivered", f"{folder.name}: {bid} was already claimed -> {dest}",
                      level=30, batch_id=bid, path=str(dest))
            continue
        dest = nl.custody(claim_month, bid)
        dest.parent.mkdir(parents=True, exist_ok=True)
        os.rename(folder, dest)              # atomic on one volume: a half-claimed batch cannot exist
        ctrl.upsert_batch(_base_row(bid, cf, claim_month, dest, now, run_id))
        out["claimed"].append(bid)
        log_event(task.log, "batch_claimed", f"{folder.name} -> {bid} ({cf.files_declared} files declared, "
                  f"contract {cf.contract})", batch_id=bid, lote=cf.lote, files_declared=cf.files_declared,
                  contract=cf.contract, path=str(dest))
    return out


# ------------------------------------------------------------------------------------------------- custody check
def check_files(cf: ControlFile, found: dict[str, tuple[int, str]]) -> list[dict[str, Any]]:
    """One row per file name declared or found: OK / MISSING / EXTRA / HASH_MISMATCH."""
    rows = []
    for name in sorted(set(cf.files) | set(found)):
        size, sha = found.get(name, (None, None))
        dsize, dsha = cf.files.get(name, (None, None))
        if not cf.lists_files:
            status = "OK"                    # contract 1: nothing declared per file, only the count is compared
        elif name not in found:
            status = "MISSING"
        elif name not in cf.files:
            status = "EXTRA"
        elif sha != dsha or size != dsize:
            status = "HASH_MISMATCH"
        else:
            status = "OK"
        rows.append({"file_name": name, "bytes": size, "sha256": sha, "declared_bytes": dsize,
                     "declared_sha256": dsha, "status": status})
    return rows


def check_custody(task: TaskRun, ctrl: CtrlStore, nl: NfeLanding, *, now: datetime) -> dict[str, Any]:
    known = {r["batch_id"]: r for r in ctrl.batches(PIPELINE)}
    out: dict[str, Any] = {"checked": [], "incomplete": [], "files": 0, "bytes": 0}
    for claim_month, bid, path in nl.custody_batches():
        row = known.get(bid)
        if row is not None and row["status"] != "CLAIMED":
            continue
        cf = parse_control((path / CONTROL_FILE).read_bytes())       # it parsed at claim time
        found = {p.name: sha256_file(p) for p in xml_files(path)}
        files = check_files(cf, found)
        problems = [f for f in files if f["status"] != "OK"]
        count_ok = len(found) == cf.files_declared
        status = "IN_CUSTODY" if not problems and count_ok else "INCOMPLETE"
        total_bytes = sum(size for size, _ in found.values())
        ctrl.append_delivery_files([{**f, "pipeline": PIPELINE, "batch_id": bid, "run_id": task.ctx.run_id,
                                     "checked_at": now} for f in files])
        base = row or _base_row(bid, cf, claim_month, path, now, task.ctx.run_id)
        error = None
        if status == "INCOMPLETE":
            by_status: dict[str, int] = {}
            for f in problems:
                by_status[f["status"]] = by_status.get(f["status"], 0) + 1
            error = f"declared {cf.files_declared}, found {len(found)}; " + ", ".join(
                f"{k}={v}" for k, v in sorted(by_status.items()))
            out["incomplete"].append(bid)
        ctrl.upsert_batch({**base, "files_found": len(found), "bytes": total_bytes, "status": status,
                           "last_run_id": task.ctx.run_id, "last_error": error, "updated_at": now})
        out["checked"].append(bid)
        out["files"] += len(found)
        out["bytes"] += total_bytes
        log_event(task.log, "batch_custody", f"{bid}: {status}, {len(found)} files, {total_bytes / 1024 ** 2:.1f} MiB"
                  + (f" ({error})" if error else ""), batch_id=bid, status=status, files_found=len(found),
                  files_declared=cf.files_declared, bytes=total_bytes, problems=len(problems))
    return out


def run_claim(task: TaskRun, ctrl: CtrlStore, nl: NfeLanding, *, now: datetime | None = None,
              stall_hours: float = STALL_HOURS_DEFAULT) -> dict[str, Any]:
    now = now or _now()
    claimed = claim_inbox(task, ctrl, nl, now=now)
    checked = check_custody(task, ctrl, nl, now=now)
    task.set(files_total=checked["files"], files_ok=checked["files"], bytes_in=checked["bytes"])
    task.metric(batches_claimed=len(claimed["claimed"]), batches_rejected=len(claimed["rejected"]),
                batches_redelivered=len(claimed["redelivered"]), batches_checked=len(checked["checked"]),
                batches_incomplete=len(checked["incomplete"]), inbox_in_progress=len(claimed["in_progress"]),
                inbox_oldest_in_progress_h=round(claimed["oldest_h"], 2))
    task.check("nfe.inbox_stalled", claimed["oldest_h"] <= stall_hours, observed=round(claimed["oldest_h"], 2),
               threshold=stall_hours, message=f"{len(claimed['in_progress'])} folder(s) without {CONTROL_FILE}",
               folders=claimed["in_progress"][:20])
    task.check("nfe.delivery_redelivered", not claimed["redelivered"], observed=len(claimed["redelivered"]),
               threshold=0, message="batches already claimed arrived again", batches=claimed["redelivered"][:20])
    task.check("nfe.delivery_incomplete", not checked["incomplete"], observed=len(checked["incomplete"]),
               threshold=0, message="batches whose files differ from the control file",
               batches=checked["incomplete"][:20])
    if not (claimed["claimed"] or claimed["rejected"] or checked["checked"]):
        raise TaskSkipped("no complete batch in the inbox and none waiting for its custody check")
    return {**claimed, **checked}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--ctrl", choices=("delta", "memory"), default="delta",
                        help="memory = no Spark, control state not persisted (debug only)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        s = get_settings()
        nl = NfeLanding.from_uri(s.landing_uri)
        stall = float(s.get("NFE_INBOX_STALL_HOURS", str(STALL_HOURS_DEFAULT)))
        if args.ctrl == "memory":
            run_claim(task, InMemoryCtrl(), nl, stall_hours=stall)
            return
        from pipelines.commons.spark import spark_session

        with spark_session(TASK_ID, master=s.ctrl_spark_master, conf={"spark.sql.shuffle.partitions": "4"}) as spark:
            run_claim(task, DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure(), nl, stall_hours=stall)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="landing", params={"ctrl": args.ctrl})


if __name__ == "__main__":
    sys.exit(main())
