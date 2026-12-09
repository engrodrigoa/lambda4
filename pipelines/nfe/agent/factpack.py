"""NF-e agent fact pack (ADR 0015 §3): the only input of the writer, built from the catalog's results.

    route -> resolve (latest batch, month -> batch, key, months) -> catalog queries -> facts + legal basis + stamp

A fact pack holds the intent and its resolved parameters, the facts, the legal basis (provisions with their text,
and the grounds that are not articles), the rule ids and batches it speaks of, the stamp and the queries it ran
(name, parameters, rows: timings go to the trace, so the same gold and request give the same `sha`).

Refusals, never invented answers:
    Refused("gold_stale")     an audit run no gold build consumed: findings newer than the gold
    Refused("gold_empty")     no gold build at all
    Clarify(<reason>)         unknown batch / key / month, a month with several batches, empty facts
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pipelines.nfe.agent import render
from pipelines.nfe.agent.catalog import Gold
from pipelines.nfe.agent.legal import LAW_NAME, LegalSource, ground_ids, ground_label, label_of, path_of

TOP = 10                       # items / issuers / ranking rows shown
NT_NAME = "NT 2025.002"


class Clarify(Exception):
    def __init__(self, reason: str, **detail):
        super().__init__(reason)
        self.reason, self.detail = reason, detail


class Refused(Exception):
    def __init__(self, reason: str, **detail):
        super().__init__(reason)
        self.reason, self.detail = reason, detail


def jsonable(v: Any) -> Any:
    """Decimals as strings (exact), dates as ISO, tuples as lists: the form that is hashed and stored."""
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, datetime | date):
        return v.isoformat()
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    if isinstance(v, list | tuple):
        return [jsonable(x) for x in v]
    return v


def canonical(obj: Any) -> str:
    return json.dumps(jsonable(obj), sort_keys=True, ensure_ascii=False, separators=(",", ":"))


@dataclass
class FactPack:
    intent: str
    params: dict
    facts: dict
    legal_basis: list[dict]
    rules: list[str]
    batches: list[dict]
    stamp: dict
    queries: list[dict] = field(default_factory=list)

    def body(self) -> dict:
        return {"intent": self.intent, "params": self.params, "facts": self.facts, "legal_basis": self.legal_basis,
                "rules": self.rules, "batches": self.batches, "stamp": self.stamp, "queries": self.queries}

    def to_json(self) -> dict:
        return jsonable(self.body())

    @property
    def sha(self) -> str:
        return hashlib.sha256(canonical(self.body()).encode()).hexdigest()


# --------------------------------------------------------------------------- pieces
def gold_state(gold: Gold) -> dict:
    state = gold.one("gold_state")
    if state is None:
        raise Refused("gold_empty")
    return state


def stamp(gold: Gold, state: dict, legal: LegalSource) -> dict:
    rs = gold.one("rule_set", version=state["rule_set_version"]) or {}
    rtc = gold.one("rtc_version", seq=state["rtc_seq"]) or {}
    return {"rule_set_version": state["rule_set_version"], "rule_set_sha": rs.get("rule_set_sha"),
            "rule_set_promoted": bool(rs.get("promoted")), "rtc_seq": state["rtc_seq"], "rtc_sha": rtc.get("rtc_sha"),
            "law_version": legal.law_version, "law": LAW_NAME, "nt": NT_NAME, "gold_run_id": state["gold_run_id"],
            "gold_built_at": state["gold_built_at"]}


def legal_basis(legal: LegalSource, rules: list[dict], codes: list[str]) -> tuple[list[dict], list[dict]]:
    """(provisions with text, grounds that are not articles), each with the rules / codes that bring it in."""
    sources: dict[str, list[str]] = {}
    other: dict[str, list[str]] = {}
    for r in rules:
        for pid in ground_ids(r.get("grounds")):
            sources.setdefault(pid, []).append(r["rule_id"])
        for g in r.get("grounds") or []:
            if (label := ground_label(g)) is not None and r["rule_id"] not in other.setdefault(label, []):
                other[label].append(r["rule_id"])
    for code, ids in legal.anchors(codes).items():
        for pid in ids:
            sources.setdefault(pid, []).append(code)
    texts = legal.provisions(list(sources))
    basis = [{"id": pid, "label": label_of(pid), "path": path_of(pid), "sources": src, "texto": texts.get(pid),
              "text_available": pid in texts} for pid, src in sources.items()]
    return basis, [{"label": k, "sources": v} for k, v in other.items()]


def _batch_seal(row: dict) -> dict:
    return {"batch_id": row.get("_batch_id") or row.get("batch_id"), "conferido": bool(row.get("conferido")),
            "not_conferido": list(row.get("not_conferido") or [])}


# --------------------------------------------------------------------------- per intent
def _resolve_batch(gold: Gold, params: dict) -> str:
    if params.get("batch_id"):
        bid = params["batch_id"]
        if gold.one("batch_index", batch_id=bid) is None:
            raise Clarify("batch_not_in_gold", batch_id=bid)
        return bid
    if params.get("latest"):
        row = gold.one("slot_batch_latest")
        if row is None:
            raise Clarify("no_batch_in_gold")
        return row["value"]
    month = params.get("month")
    rows = gold.run("month_batches", month=month)
    if not rows:
        raise Clarify("month_not_in_gold", month=month)
    if len(rows) > 1:
        raise Clarify("month_has_many_batches", month=month, batches=[r["batch_id"] for r in rows])
    return rows[0]["batch_id"]


def audit_batch(gold: Gold, legal: LegalSource, params: dict) -> dict:
    bid = _resolve_batch(gold, params)
    idx = gold.one("batch_index", batch_id=bid)
    summary = gold.one("batch_summary", batch_id=bid)
    notes = gold.one("batch_notes", batch_id=bid)
    rules = gold.run("batch_rules", batch_id=bid)
    run_id = idx["last_audit_run_id"]
    facts = {
        "batch": {"batch_id": bid, "issue_months": idx["issue_months"], "findings": idx["findings"],
                  "findings_critical": idx["findings_critical"], "gap_findings": idx["gap_findings"],
                  "items_with_findings": idx["items_with_findings"], "at_stake": idx["at_stake"],
                  "delta_total": idx["delta_total"], "audit_run_id": run_id, "audited_at": idx["last_audited_at"]},
        "summary": summary, "notes": notes, "rules": rules,
        "shares": {"items_with_findings_pct": render.share(summary["items_with_findings"], summary["items"])},
        "top_items": gold.run("batch_top_items", batch_id=bid, limit=TOP),
        "issuers": gold.run("batch_issuers", batch_id=bid, limit=TOP),
        "coverage": gold.run("run_coverage", run_id=run_id) if run_id else [],
        "not_judged": gold.run("run_not_judged", run_id=run_id) if run_id else [],
    }
    codes = [r["cclasstrib"] for r in gold.run("batch_codes", batch_id=bid)]
    return {"params": {"batch_id": bid}, "facts": facts, "rules": rules, "codes": codes, "batches": [_batch_seal(idx)]}


def explain_note(gold: Gold, legal: LegalSource, params: dict) -> dict:
    chave = params["chave_acesso"]
    header = gold.one("note_header", chave=chave)
    if header is None:
        raise Clarify("note_not_in_gold", chave_acesso=chave)
    findings = gold.run("note_findings", chave=chave)
    idx = gold.one("batch_index", batch_id=header["_batch_id"])
    note = {k: v for k, v in header.items() if k not in ("_gold_run_id", "built_at", "_batch_id")}
    note["batch_id"] = header["_batch_id"]
    facts = {"note": note, "items": gold.run("note_items", chave=chave), "findings": findings}
    rules = {}
    for fd in findings:
        rules.setdefault(fd["rule_id"], {"rule_id": fd["rule_id"], "grounds": fd.get("grounds")})
    codes = sorted({fd["cclasstrib"] for fd in findings if fd.get("cclasstrib")})
    return {"params": {"chave_acesso": chave}, "facts": facts, "rules": list(rules.values()), "codes": codes,
            "batches": [_batch_seal(idx)] if idx else [{"batch_id": header["_batch_id"], "conferido": False,
                                                       "not_conferido": ["batch_not_in_index"]}]}


def indicator(gold: Gold, legal: LegalSource, params: dict) -> dict:
    in_gold = [r["month"] for r in gold.run("gold_months")]
    months = params.get("months") or in_gold
    missing = [m for m in months if m not in in_gold]
    if missing or not months:
        raise Clarify("months_not_in_gold", months=missing or months, gold_months=in_gold)
    dim = params["dimension"]
    rows = gold.run(f"indicator_{dim}", months=months, limit=TOP)
    if params.get("metric") == "findings":
        rows = sorted(rows, key=lambda r: (-(r["findings"] or 0), str(r[dim])))
    total = gold.one(f"indicator_total_{dim}", months=months)
    facts = {"dimension": dim, "metric": params.get("metric", "at_stake"), "months": months, "rows": rows,
             "total": total, "months_named": bool(params.get("months"))}
    rules = []
    if dim == "rule_id":
        cat = {r["rule_id"]: r for b in gold.run("months_batches", months=months)
               for r in gold.run("batch_rules", batch_id=b["batch_id"])}
        rules = [{"rule_id": r["rule_id"], "grounds": cat.get(r["rule_id"], {}).get("grounds")} for r in rows]
    codes = [r["cclasstrib"] for r in rows] if dim == "cclasstrib" else []
    batches = [_batch_seal(b) for b in gold.run("months_batches", months=months)]
    return {"params": {"dimension": dim, "months": months, "metric": facts["metric"]}, "facts": facts,
            "rules": rules, "codes": codes, "batches": batches}


BUILDERS = {"audit_batch": audit_batch, "explain_note": explain_note, "indicator": indicator}


def _empty(intent: str, facts: dict) -> bool:
    if intent == "indicator":
        return not facts["rows"]
    if intent == "audit_batch":
        return not facts["summary"] or not facts["summary"]["items"]
    return not facts.get("note")


def build(intent: str, params: dict, gold: Gold, legal: LegalSource, state: dict | None = None) -> FactPack:
    """The fact pack of an answerable intent, or Refused / Clarify."""
    state = state or gold_state(gold)
    if state.get("pending_audit_runs"):
        raise Refused("gold_stale", pending_audit_runs=state["pending_audit_runs"])
    start = len(gold.log)
    st = stamp(gold, state, legal)
    got = BUILDERS[intent](gold, legal, params)
    if _empty(intent, got["facts"]):
        raise Clarify("no_facts", **got["params"])
    basis, other = legal_basis(legal, got["rules"], got["codes"])
    facts = dict(got["facts"])
    facts["other_grounds"] = other
    rule_ids = sorted({r["rule_id"] for r in got["rules"]})
    queries = [{"name": q.name, "params": q.params, "rows": q.rows} for q in gold.log[start:]]
    return FactPack(intent, got["params"], facts, basis, rule_ids, got["batches"], st, queries)
