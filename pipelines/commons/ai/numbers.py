"""Percentages an LLM text states that no source states: the costliest invention for a tax auditor.

Shared by the RTC explanations (rtc04, ADR 0022 of datalabs) and the LC 214 answers (lc06, lambda4 ADR 0010): a
percentage in the answer must be in the law shown or in the official table's facts. Deterministic, no LLM.
"""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation

_PCT = re.compile(r"(\d{1,3}(?:[.,]\d+)?)\s*(?:%|por\s+cento)", re.IGNORECASE)


def pct(value) -> str:
    """60.0000 -> '60%', 12.5 -> '12,5%' (the Portuguese decimal comma, as the law writes it)."""
    d = Decimal(str(value)).normalize()
    text = format(d, "f")
    return text.replace(".", ",") + "%"


def percents(text: str | None) -> set[Decimal]:
    out = set()
    for m in _PCT.finditer(text or ""):
        try:
            out.add(Decimal(m.group(1).replace(",", ".")).normalize())
        except InvalidOperation:
            continue
    return out


def ungrounded_numbers(answer: str | None, *sources: str | None) -> list[str]:
    """Percentages in `answer` that no source states (table facts, law shown)."""
    known = set().union(*(percents(s) for s in sources)) if sources else set()
    return sorted(pct(p) for p in percents(answer) - known)
