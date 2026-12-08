"""NF-e agent router (ADR 0015 §1): the auditor's request -> one intent and its parameters, by rules (no LLM).

    "audite o lote lote_20261206T172935__ac73e58e8d47"      -> audit_batch   batch_id
    "relatório do último lote" / "audite o lote de outubro"  -> audit_batch   latest / month (resolved by the agent)
    "explique a nota 52261011222333000181550010000000011234567890"  -> explain_note  chave_acesso
    "quanto de IBS em risco por cClassTrib em outubro?"      -> indicator     dimension, months, metric
    "prepare a notificação do emitente X"                    -> draft_notice  refused until milestone 6 (ADR 0016)
    "o que diz o art. 138?" / "o que é a 200034?"           -> law / rtc     delegated to the LC 214 assistant
    anything else                                            -> out_of_scope

The router needs no database: months come back as YYYYMM ints (a bare month name gets `default_year`), batches as
ids or the words "latest" / a month, and the agent resolves them against the gold (unknown -> clarify).
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field

MONTHS = {"janeiro": 1, "fevereiro": 2, "marco": 3, "abril": 4, "maio": 5, "junho": 6, "julho": 7, "agosto": 8,
          "setembro": 9, "outubro": 10, "novembro": 11, "dezembro": 12}
DIMENSIONS = {"cclasstrib": ("cclasstrib", "classtrib", "classificacao tributaria", "codigo de classificacao",
                             "codigos", "codigo"),
              "emit_cnpj": ("emitente", "emitentes", "contribuinte", "contribuintes", "empresa", "empresas", "cnpj"),
              "rule_id": ("regra", "regras"),
              "emit_uf": ("uf", "ufs", "estado", "estados")}
INTENTS = ("audit_batch", "explain_note", "indicator", "draft_notice", "law", "rtc", "clarify", "out_of_scope")

BATCH_ID = re.compile(r"\blote_[A-Za-z0-9]+__[0-9a-f]{12}\b")
# cUF + AAMM (6 digits), CNPJ (12 alphanumeric + 2 check digits), then model .. DV (24 digits)
CHAVE = re.compile(r"(?<![0-9A-Z])([0-9]{6}[0-9A-Z]{12}[0-9]{26})(?![0-9A-Z])")
MONTH_NAME = re.compile(r"\b(" + "|".join(MONTHS) + r")(?:\s+(?:de\s+)?(\d{4}))?\b")
MONTH_NUM = re.compile(r"(?<![\d/.-])(?:(\d{1,2})/(\d{4})|(\d{4})-(\d{2})|(20\d{2})(0[1-9]|1[0-2]))(?![\d/.-])")
W_BATCH = re.compile(r"\blotes?\b")
W_AUDIT = re.compile(r"\baudit|\brelatorio\b|\bparecer\b|\bresum|\banalis|\bexamin|\bverifi")
W_LATEST = re.compile(r"\bultimo\b|\bmais recente\b|\bnovo\b")
W_NOTE = re.compile(r"\bnota\b|\bnf-?e\b|\bchave\b|\bdossie\b")
W_INDICATOR = re.compile(r"\bquanto\b|\bquantos\b|\branking\b|\bmaiores\b|\bmais\b.*\brisco\b|\btop\b|\bindicador|"
                         r"\bpor\s+(?:" + "|".join(w for ws in DIMENSIONS.values() for w in ws) + r")\b")
W_NOTICE = re.compile(r"\bnotifica|\bautorregulariza|\bauto-regulariza|\bcarta\b.*\bcontribuinte")
W_FINDINGS = re.compile(r"\bachados?\b|\bdivergen|\bfiscaliz|\bconformidade\b")
W_METRIC_COUNT = re.compile(r"\bquantos\b|\bachados\b|\bnumero de\b")


@dataclass
class Route:
    intent: str
    params: dict = field(default_factory=dict)
    reason: str | None = None              # why clarify / out_of_scope / refused
    delegate: str | None = None            # law | rtc: the LC 214 route


def plain(text: str) -> str:
    t = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in t if not unicodedata.combining(c)).lower()


def months_in(text: str, default_year: int | None) -> list[int]:
    """Issue months named in the request, as YYYYMM, in order of appearance, each once."""
    p = plain(text)
    found: list[tuple[int, int]] = []
    for m in MONTH_NAME.finditer(p):
        year = int(m.group(2)) if m.group(2) else default_year
        if year:
            found.append((m.start(), year * 100 + MONTHS[m.group(1)]))
    for m in MONTH_NUM.finditer(p):
        if m.group(1):
            mm, yy = int(m.group(1)), int(m.group(2))
        elif m.group(3):
            yy, mm = int(m.group(3)), int(m.group(4))
        else:
            yy, mm = int(m.group(5)), int(m.group(6))
        if 1 <= mm <= 12 and 2000 <= yy <= 2099:
            found.append((m.start(), yy * 100 + mm))
    out: list[int] = []
    for _, ym in sorted(found):
        if ym not in out:
            out.append(ym)
    return out


def dimension_in(p: str) -> str | None:
    best = None
    for dim, words in DIMENSIONS.items():
        for w in words:
            m = re.search(r"\b" + re.escape(w) + r"\b", p)
            if m and (best is None or m.start() < best[0]):
                best = (m.start(), dim)
    return best[1] if best else None


def route(request: str, *, default_year: int | None = None, lc214=None) -> Route:
    """`lc214(request) -> 'law' | 'rtc' | None` asks the LC 214 router whether the request is its own (injected, so
    this module stays without a database)."""
    text = (request or "").strip()
    if not text:
        return Route("clarify", reason="empty_request")
    p = plain(text)
    chave = CHAVE.search(text.replace(" ", ""))
    batch = BATCH_ID.search(text)
    months = months_in(text, default_year)

    if W_NOTICE.search(p):
        return Route("draft_notice", {"batch_id": batch.group(0) if batch else None},
                     reason="notice_needs_verdicts")
    if chave:
        return Route("explain_note", {"chave_acesso": chave.group(1)})
    if batch:
        return Route("audit_batch", {"batch_id": batch.group(0)})
    if W_INDICATOR.search(p) and (W_FINDINGS.search(p) or "risco" in p or dimension_in(p)):
        dim = dimension_in(p)
        if dim is None:
            return Route("clarify", {"months": months}, reason="indicator_without_dimension")
        metric = "findings" if W_METRIC_COUNT.search(p) and "risco" not in p else "at_stake"
        return Route("indicator", {"dimension": dim, "months": months, "metric": metric})
    if W_BATCH.search(p) and (W_AUDIT.search(p) or W_LATEST.search(p) or months):
        if W_LATEST.search(p):
            return Route("audit_batch", {"latest": True})
        if months:
            return Route("audit_batch", {"month": months[0]})
        return Route("clarify", reason="batch_not_named")
    if W_NOTE.search(p) and (W_AUDIT.search(p) or "expli" in p):
        return Route("clarify", reason="note_key_missing")
    if lc214 is not None:
        own = lc214(text)
        if own in ("law", "rtc"):
            return Route(own, delegate=own, reason="lc214_assistant")
    return Route("out_of_scope", reason="not_an_audit_request")
