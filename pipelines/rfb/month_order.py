"""Which reference month may be applied to the RFB silver SCD2 tables (one rule for rfb00_preflight and rfb04_silver).

SCD2 history only grows forward: the first month loaded is the baseline, and older months cannot be inserted later
without rebuilding silver. So the first month is a decision (RFB_START_MONTH), never whatever month ran first: if the
first run fails and a later month is already queued, that month must not become the baseline.
"""
from __future__ import annotations

from pipelines.commons.refmonth import RefMonth
from pipelines.commons.settings import get_settings

DEFAULT_START_MONTH = "2026-07"     # owner decision 2026-11-30 (the source publishes 2023-05 onwards)


def start_month() -> RefMonth:
    return RefMonth.parse(get_settings().get("RFB_START_MONTH") or DEFAULT_START_MONTH)


def decide_order(last_applied: int | None, ref: RefMonth, allow_gap: bool = False, *, start: RefMonth) -> str:
    """'apply' | 'reapply' | 'block:<reason>' (pure function: unit-tested). `allow_gap` never moves the baseline."""
    if last_applied is None:
        if ref == start:
            return "apply"
        return f"block:baseline (nothing applied yet, {ref} requested: RFB_START_MONTH is {start})"
    last = RefMonth.parse(last_applied)
    if ref == last:
        return "reapply"
    if ref == last.next():
        return "apply"
    if ref > last.next():
        return "apply" if allow_gap else f"block:gap ({last} applied, {ref} requested, missing {last.next()})"
    return f"block:past month ({ref} requested, {last} already applied; rebuild to change history)"
