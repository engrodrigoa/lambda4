"""Pure helpers of the LC 214 chat (no Streamlit, no database): what the page shows for one answer, and the gate that
lets one question at a time reach the local model. Unit-tested."""
from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

# mid-tone colours: readable on Streamlit's light and dark themes (named "blue" vanished on the dark one)
OUTCOME_LABEL = {
    "answered": ("Resposta", "#3fb950"),
    "structure": ("Texto da lei (consulta direta)", "#58a6ff"),
    "classification": ("Classificação oficial (consulta direta)", "#58a6ff"),
    "clarify": ("Pergunta ambígua", "#d29922"),
    "refusal": ("Não consta", "#d29922"),
    "error": ("Erro", "#f85149"),
}

REFUSAL_EXPLAINED = {
    "no_context": "o retriever não achou trecho da lei para fundamentar (barreira 1, o modelo não foi chamado)",
    "clarify": "a citação é ambígua ou não existe: o roteador pede esclarecimento em vez de adivinhar (barreira 1)",
    "model": "o modelo leu o contexto e disse que ele não responde a pergunta (barreira 2)",
    "no_valid_citation": "a resposta não citava nenhum dispositivo que estava no contexto (barreira 3)",
    "invalid_json": "o modelo não devolveu o JSON do contrato",
    "truncated": "a resposta foi cortada pelo limite de tokens",
}


@dataclass(frozen=True)
class Timing:
    retrieval_s: float | None
    load_s: float | None
    prompt_s: float | None
    answer_s: float | None
    total_s: float | None
    queue_s: float | None = None

    def line(self) -> str:
        parts = [f"{name} {v:.1f}s" for name, v in (("fila", self.queue_s), ("busca", self.retrieval_s),
                                                     ("carga do modelo", self.load_s),
                                                     ("leitura do prompt", self.prompt_s),
                                                     ("geração", self.answer_s)) if v]
        return " · ".join(parts) + (f" — total {self.total_s:.1f}s" if self.total_s else "")


# shown line by line (the text of the law, the table's facts), not as prose
LINE_OUTCOMES = ("structure", "classification")


def outcome_of(route: str, answerable: bool, refusal: str | None, intent: str | None = None) -> str:
    if route == "sql":
        return "structure"
    if route == "rtc" and intent == "lookup":                 # the cClassTrib table, no LLM (ADR 0010)
        return "classification"
    if refusal == "clarify":
        return "clarify"
    return "answered" if answerable else "refusal"


def cited(citations: list[dict]) -> list[dict]:
    """Valid citations, each once, in the order the answer gave them: what the reader may click to verify."""
    out, seen = [], set()
    for c in citations:
        if c.get("status") != "valid":
            continue
        for pid in c.get("ids") or []:
            if pid not in seen:
                seen.add(pid)
                out.append({"id": pid, "label": c.get("text") or pid})
    return out


def dropped(citations: list[dict]) -> list[str]:
    """Citations the barrier removed (outside the context or not found): shown so the reader sees what was refused."""
    return [f"{c.get('text')} ({c.get('status')})" for c in citations
            if c.get("status") in ("outside_context", "not_found")]


def history_markdown(turns: list[dict]) -> str:
    """The conversation as Markdown (download button): question, answer, citations, trace id."""
    lines = ["# Conversa · LC 214/2025 (lambda4)", ""]
    for i, t in enumerate(turns, 1):
        lines += [f"## {i}. {t['question']}", "", t["answer"], ""]
        if t.get("citations"):
            lines.append("Fundamentos: " + "; ".join(c["label"] for c in t["citations"]))
        if (t.get("classes") or {}).get("codes"):
            lines.append("Classificações (cClassTrib) nesses dispositivos: " + ", ".join(t["classes"]["codes"]))
        lines += [f"_trace {t.get('trace_id')} · {OUTCOME_LABEL.get(t.get('outcome'), (t.get('outcome'),))[0]}_", ""]
    return "\n".join(lines)


def numbers_warning(numbers: list[str]) -> str:
    """A percentage the answer states that neither the law shown nor the table's facts state (ADR 0010)."""
    return (f"Percentual sem fonte: {', '.join(numbers)} não aparece nos trechos da lei mostrados nem nos dados da "
            "tabela. Confira no texto antes de usar.")


def rtc_card_title(codes: list[str], rtc_sha: str | None) -> str:
    """The card of a question about a code: the table's facts the model read (never cited as law)."""
    version = f", versão {rtc_sha[:12]}" if rtc_sha else ""
    return f"Classificação oficial cClassTrib {', '.join(codes)} — dados da tabela da Receita{version}"


def meta_line(route: str, timing: Timing) -> str:
    """The grey line under the badge: route and timing, without a dangling separator when nothing was timed."""
    return " · ".join(x for x in (f"rota {route}", timing.line()) if x)


def md_escape(text: str) -> str:
    """Text shown with st.markdown: `$` would start LaTeX in Streamlit ("R$ 10 ... R$ 20" becomes a formula)."""
    return (text or "").replace("$", "\\$")


def law_markdown(text: str) -> str:
    """The text of the law as lc06 renders it (one provision per line, nested by two spaces, anchors separated by a
    blank line) kept as lines in Markdown: hard line breaks, nesting as non-breaking spaces (leading spaces would
    become a code block), and the characters Markdown would read as emphasis or LaTeX escaped."""
    blocks = []
    for block in (text or "").split("\n\n"):
        lines = []
        for line in block.split("\n"):
            body = line.lstrip(" ")
            if body:
                depth = len(line) - len(body)
                lines.append("\u00a0" * 2 * depth + md_escape(body).replace("*", "\\*").replace("_", "\\_"))
        blocks.append("  \n".join(lines))
    return "\n\n".join(b for b in blocks if b)


# --------------------------------------------------------------------------- one question at a time
class GateBusy(TimeoutError):
    """The model stayed busy longer than the caller would wait."""


class Gate:
    """One call at a time to the local model, shared by every session of the chat process.

    Ollama runs one request at a time here (OLLAMA_NUM_PARALLEL=1): a second question would wait INSIDE Ollama,
    invisible, with its HTTP timeout already running, and fail after LC214_GEN_TIMEOUT_S (seen 2026-11-29: a
    question re-asked in a new conversation timed out behind the first). Waiting here instead shows the reader the
    queue, starts the HTTP timeout only when the model is free, and lets the trace record the wait (queue_ms)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.holder: str | None = None
        self.since: float | None = None

    def busy(self) -> tuple[str, float] | None:
        """(what holds the model, for how many seconds), or None when it is free."""
        holder, since = self.holder, self.since
        return (holder or "?", time.monotonic() - since) if self._lock.locked() and since else None

    @contextmanager
    def hold(self, what: str, on_wait: Callable[[float, str, float], None] | None = None,
             max_wait_s: float | None = None, poll_s: float = 1.0) -> Iterator[float]:
        """Hold the model for `what`; yields the seconds waited. `on_wait(waited_s, holder, held_s)` is called about
        every `poll_s` while another call holds it; past `max_wait_s` (0 = do not wait) raises GateBusy."""
        t0 = time.monotonic()
        while not (self._lock.acquire(blocking=False) if max_wait_s == 0 else self._lock.acquire(timeout=poll_s)):
            waited = time.monotonic() - t0
            if max_wait_s is not None and waited >= max_wait_s:
                raise GateBusy(f"the local model is busy ({self.holder}); waited {waited:.0f}s")
            if on_wait:
                busy = self.busy()
                on_wait(waited, *(busy or ("?", 0.0)))
        self.holder, self.since = what, time.monotonic()
        try:
            yield round(time.monotonic() - t0, 2)
        finally:
            self.holder = self.since = None
            self._lock.release()


class GatedLLM:
    """An LLM client whose generate() goes through a Gate; everything else (model, model_digest...) is the client's.
    The reply carries `queue_s` (seconds waited), which lc06 records apart from the LLM latency."""

    def __init__(self, llm, gate: Gate, what: str, on_wait: Callable[[float, str, float], None] | None = None,
                 max_wait_s: float | None = None):
        self._llm, self._gate, self._what, self._on_wait, self._max_wait_s = llm, gate, what, on_wait, max_wait_s

    def __getattr__(self, name):
        return getattr(self._llm, name)

    def generate(self, system, prompt, schema, options):
        with self._gate.hold(self._what, self._on_wait, self._max_wait_s) as queued:
            resp = self._llm.generate(system, prompt, schema, options)
        return {**resp, "queue_s": queued}
