"""The official cClassTrib table as the LC 214 RAG serves it (lambda4 ADR 0010, level 2: route `rtc`).

One read of the current table (the `rtc.*` views), the bridge (`ai.rtc_lc214_fundamento`) and the stored
explanations (`ai.rtc_cclasstrib_explicacao`), turned into what the RAG needs:

    index        router.RtcIndex: code -> tax group + the LC 214 provisions the bridge links (the router's input)
    lookup_text  "o que é a 410026?": the table's facts + the stored explanation, or the law's text when the
                 explanation is missing or stale; no LLM at question time
    facts_block  the table's facts for the prompt of a question ("a 410026 permite crédito?"), after the law

The table is a source of FACTS shown to the reader and to the model, never something the answer cites: lc06's
barriers still accept only LC 214 provisions the context showed. A stored explanation is used only when it is
current: generated (`explained` or the fixed `no_anchor` text), not waiting for regeneration (`pendente`), and from
the same table version that is loaded now (`rtc_sha`).

Reuses rtc04's reader and facts (one wording of the table everywhere). lc06 never imports this module: the caller
(chat, lc05/lc06 golden runs, CLI) loads it and passes it in, so the LLM step has no dependency on the RTC.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from pipelines.lc214.router import RtcEntry, RtcIndex, wants_is
from pipelines.rtc.rtc04_explain import Classe, facts, read_classes

USABLE = ("explained", "no_anchor")
# gemma writes the JSON `citations` again at the end of the text ("Citations:\n- artigo: 133, ...", 37 of the first 50
# explanations): the page already lists the provisions under "Fundamentos", so the copy is cut when shown
CITATION_TAIL = re.compile(r"\n\s*(?:\*\*)?cita(?:tions?|ç(?:ões|ao))(?:\*\*)?\s*:.*\Z", re.IGNORECASE | re.DOTALL)


def clean_explanation(text: str) -> str:
    return CITATION_TAIL.sub("", text or "").rstrip()


@dataclass
class Served:
    """One current classification with its stored explanation (when it can be shown)."""
    classe: Classe
    explanation: str | None = None
    outcome: str | None = None


@dataclass
class RtcServing:
    index: RtcIndex
    by_code: dict[str, list[Served]] = field(default_factory=dict)
    rtc_sha: str | None = None

    def selected(self, codes: list[str], question: str = "") -> list[Served]:
        """The rows of the codes, Imposto Seletivo only when the question says so (the router's own rule)."""
        only_is = wants_is(question)
        out = []
        for code in codes:
            rows = self.by_code.get(code, [])
            out += [s for s in rows if s.classe.grupo_tributo == "IS"] or rows if only_is else rows
        return out

    def facts_block(self, codes: list[str], question: str = "") -> str:
        return "\n\n".join(facts(s.classe) for s in self.selected(codes, question))

    def lookup_text(self, codes: list[str], question: str = "", law_text=None) -> str:
        """Facts + explanation per classification. `law_text(anchors) -> str` renders the law when there is no
        current explanation (lc06 passes its structure renderer)."""
        parts = []
        for s in self.selected(codes, question):
            body = facts(s.classe)
            if s.explanation and s.outcome == "explained":
                body += ("\n\nExplicação (gerada a partir da LC 214/2025; citações conferidas):\n"
                         + clean_explanation(s.explanation))
            elif s.explanation and s.outcome == "no_anchor":
                body += "\n\n" + s.explanation
            elif s.classe.anchors and law_text:
                body += ("\n\nA explicação desta classificação ainda não foi gerada. Fundamento na LC 214/2025:\n\n"
                         + law_text(s.classe.anchors))
            parts.append(body)
        return "\n\n".join(parts)


def current(c: Classe, today: date | None = None) -> bool:
    end = c.dt_fim_vigencia
    return end is None or end >= (today or date.today())


def build(classes: list[Classe], explanations: dict[int, dict], rtc_sha: str | None,
          today: date | None = None) -> RtcServing:
    """Pure: the current classifications (+ usable explanations) -> RtcServing. Unit-tested without a database."""
    serving = RtcServing(RtcIndex([]), rtc_sha=rtc_sha)
    entries = []
    for c in classes:
        if not current(c, today):
            continue
        e = explanations.get(c.cltr_id) or {}
        usable = (e.get("outcome") in USABLE and not e.get("pendente")
                  and (rtc_sha is None or e.get("rtc_sha") == rtc_sha))
        serving.by_code.setdefault(c.cclasstrib, []).append(
            Served(c, e.get("explicacao") if usable else None, e.get("outcome") if usable else None))
        entries.append(RtcEntry(c.cclasstrib, c.grupo_tributo, tuple(c.anchors)))
    serving.index = RtcIndex(entries)
    return serving


def load(cur) -> RtcServing | None:
    """Read the table, the bridge and the explanations; None when the RTC was never loaded here (the route then
    never fires and the RAG behaves as before ADR 0010). No cursor (a test double of the store) -> None."""
    if cur is None:
        return None
    cur.execute("SELECT to_regclass('rtc.rtc_cclasstrib') IS NOT NULL AND to_regclass('ai.rtc_lc214_fundamento') "
                "IS NOT NULL AND to_regclass('ai.rtc_cclasstrib_explicacao') IS NOT NULL")
    if not cur.fetchone()[0]:
        return None
    classes, _ = read_classes(cur)
    if not classes:
        return None
    cur.execute("SELECT sha FROM ctrl.rtc_carga ORDER BY loaded_at DESC, carga_id DESC LIMIT 1")
    row = cur.fetchone()
    cur.execute("SELECT cltr_id, outcome, explicacao, pendente, rtc_sha FROM ai.rtc_cclasstrib_explicacao")
    cols = [d[0] for d in cur.description]
    explanations = {r[0]: dict(zip(cols, r)) for r in cur.fetchall()}
    return build(classes, explanations, row[0] if row else None)
