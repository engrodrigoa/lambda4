"""Independent recomputation of the Δ of every finding (milestone 4, design 0003 §3.2 lane 4: "Δ recomputed
independently from silver = Δ in gold").

Plain Python with `Decimal` (half-up, as Spark's `round`), written from ADR 0013 §5 and its as-built amendment, and
**importing nothing from the engine** (`audit_rules.py`). Inputs per finding:

  * the declared values of the item, read again from `nfe_silver.item` (the note totals and the sums of all the note's
    items from silver for E01);
  * the reference parameter the finding cites in `expected` (the reduction for C01, the rate for C02, the effective
    rate for C03, the base for D01, the original's effective rate for F02); B01/B02 cite no number, so their full
    rate comes from `nfe_ref.rate_seed` as of the finding's `rtc_seq` on the issue date.

What it proves: the engine's arithmetic (rounding, deferral, refund, null handling) and, summed, that the gold
neither creates nor loses value. Whether the parameter itself is right is the findings gate's job (ground truth).
A finding with a Δ and no formula here is a mismatch: a new rule with a Δ must come with its recomputation.
"""
from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal, getcontext
from typing import Any

getcontext().prec = 38
TAXES = ("cbs", "ibs_uf", "ibs_mun")
TAG = {"cbs": "CBS", "ibs_uf": "IBSUF", "ibs_mun": "IBSMun"}      # map keys of the finding (XML tag suffix)
HUNDRED = Decimal(100)
ZERO = Decimal(0)
FORMULAS = ("B01", "B02", "C01", "C02", "C03", "D01", "D02", "D03", "E01", "F02")

# silver item columns the recomputation reads (plus the key)
ITEM_FIELDS = ["vbc_ibscbs", "v_ibs", "dt_emissao"] + [
    f"{p}_{t}" for t in TAXES for p in ("p", "p_red_aliq", "p_aliq_efet", "p_dif", "v_dif", "v_devtrib", "v")]


def d(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    return value if isinstance(value, Decimal) else Decimal(str(value))


def z(value: Any) -> Decimal:
    v = d(value)
    return ZERO if v is None else v


def r2(v: Decimal | None) -> Decimal | None:
    return None if v is None else v.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def r4(v: Decimal | None) -> Decimal | None:
    return None if v is None else v.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def declared_pe(item: dict[str, Any], t: str) -> Decimal | None:
    """Declared effective rate: pAliqEfet when the reduction group is there, else the rate."""
    pe = d(item.get(f"p_aliq_efet_{t}"))
    return pe if pe is not None else d(item.get(f"p_{t}"))


def owed(item: dict[str, Any], base: Decimal | None, pe: Decimal | None, t: str) -> Decimal | None:
    """Tax owed at rate `pe` on `base`: 0 when refunded (gDevTrib), else gross (2 places) minus the deferral."""
    if z(item.get(f"v_devtrib_{t}")) > 0:
        return ZERO
    if base is None or pe is None:
        return None
    gross = r2(base * pe / HUNDRED)
    return gross - r2(gross * z(item.get(f"p_dif_{t}")) / HUNDRED)


def _minus(a: Decimal | None, b: Any) -> Decimal | None:
    b = d(b)
    return None if a is None or b is None else a - b


def recompute(rule_id: str, item: dict[str, Any], expected: dict[str, str] | None, *,
              rates: dict[str, Any] | None = None, note: dict[str, Any] | None = None) -> dict[str, Decimal | None]:
    """{cbs, ibs_uf, ibs_mun, total} for one finding, rounded as the finding stores them (2 places)."""
    exp = expected or {}
    vbc = d(item.get("vbc_ibscbs"))
    out: dict[str, Decimal | None] = {t: None for t in TAXES}
    total_only = None

    if rule_id in ("B01", "B02"):                       # the reduction does not apply: full reference rate
        for t in TAXES:
            out[t] = _minus(owed(item, vbc, d((rates or {}).get(t)), t), item.get(f"v_{t}"))
    elif rule_id == "C01":                              # declared rate x (1 - reduction in force)
        for t in TAXES:
            p = d(item.get(f"p_{t}"))
            pe = None if p is None else r4(p * (1 - z(exp.get(f"pRedAliq{TAG[t]}")) / HUNDRED))
            out[t] = _minus(owed(item, vbc, pe, t), item.get(f"v_{t}"))
    elif rule_id == "C02":                              # reference rate x (1 - declared reduction)
        for t in TAXES:
            rate = d(exp.get(f"p{TAG[t]}"))
            pe = None if rate is None else r4(rate * (1 - z(item.get(f"p_red_aliq_{t}")) / HUNDRED))
            out[t] = _minus(owed(item, vbc, pe, t), item.get(f"v_{t}"))
    elif rule_id == "C03":                              # the effective rate of the formula (declared when absent)
        for t in TAXES:
            pe = d(exp.get(f"pAliqEfet{TAG[t]}"))
            pe = pe if pe is not None else declared_pe(item, t)
            out[t] = _minus(owed(item, vbc, pe, t), item.get(f"v_{t}"))
    elif rule_id == "D01":                              # the right base at the declared rate
        base = d(exp.get("vBC"))
        for t in TAXES:
            pe = declared_pe(item, t)
            a, b = owed(item, base, pe, t), owed(item, vbc, pe, t)
            out[t] = None if a is None or b is None else a - b
    elif rule_id == "D02":                              # amount = base x declared rate - deferred - refunded
        for t in TAXES:
            if d(item.get(f"p_{t}")) is None or vbc is None:
                continue
            exp_amount = r2(r2(vbc * declared_pe(item, t) / HUNDRED) - z(item.get(f"v_dif_{t}"))
                            - z(item.get(f"v_devtrib_{t}")))
            out[t] = _minus(exp_amount, item.get(f"v_{t}"))
    elif rule_id == "D03":                              # vIBS is a sum field: total only
        parts = [d(item.get("v_ibs_uf")), d(item.get("v_ibs_mun")), d(item.get("v_ibs"))]
        total_only = None if None in parts else parts[0] + parts[1] - parts[2]
    elif rule_id == "F02":                              # gross at the original's effective rate - at the declared one
        for t in TAXES:
            if vbc is None:
                continue
            out[t] = (r2(vbc * z(exp.get(f"pe{TAG[t]}")) / HUNDRED) - r2(vbc * z(declared_pe(item, t)) / HUNDRED))
    elif rule_id == "E01":                              # the sums of all the note's items - the note totals
        n = note or {}
        for t in TAXES:
            out[t] = _minus(d(n.get(f"s_{t}")), n.get(f"v_{t}"))
    else:
        raise KeyError(f"no recomputation for rule {rule_id}")

    res = {t: r2(v) for t, v in out.items()}
    if total_only is not None or rule_id == "D03":
        res["total"] = r2(total_only)
    else:
        res["total"] = r2(sum((z(v) for v in res.values()), ZERO))
    return res


def compare(stored: dict[str, Any], recomputed: dict[str, Decimal | None]) -> list[str]:
    """Columns where the finding's stored Δ differs from the recomputation (NULL only equals NULL)."""
    diffs = []
    for k in (*TAXES, "total"):
        a, b = d(stored.get(f"delta_{k}")), recomputed.get(k)
        if (a is None) != (b is None) or (a is not None and a != b):
            diffs.append(k)
    return diffs


def rate_on(rates: list[dict[str, Any]], tax: str, day, seq: int) -> Decimal | None:
    """Reference rate of `tax` in force on `day` as of RTC version `seq` (rate seed rows; end dates inclusive)."""
    hits = [r for r in rates if r["tax"] == tax and r["_valid_from_seq"] <= seq
            and (r["_valid_to_seq"] is None or r["_valid_to_seq"] > seq)
            and r["valid_from"] <= day and (r["valid_to"] is None or day <= r["valid_to"])]
    if len(hits) > 1:
        raise ValueError(f"{len(hits)} reference rates of {tax} on {day} as of v{seq}")
    return d(hits[0]["rate"]) if hits else None
