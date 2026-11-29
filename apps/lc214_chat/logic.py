"""Pure helpers of the LC 214 chat (no Streamlit, no database): what the page shows for one answer. Unit-tested."""
from __future__ import annotations

from dataclasses import dataclass

OUTCOME_LABEL = {
    "answered": ("Resposta", "green"),
    "structure": ("Texto da lei (consulta direta)", "blue"),
    "clarify": ("Pergunta ambígua", "orange"),
    "refusal": ("Não consta", "orange"),
    "error": ("Erro", "red"),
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

    def line(self) -> str:
        parts = [f"{name} {v:.1f}s" for name, v in (("busca", self.retrieval_s), ("carga do modelo", self.load_s),
                                                     ("leitura do prompt", self.prompt_s),
                                                     ("geração", self.answer_s)) if v]
        return " · ".join(parts) + (f" — total {self.total_s:.1f}s" if self.total_s else "")


def outcome_of(route: str, answerable: bool, refusal: str | None) -> str:
    if route == "sql":
        return "structure"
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
        lines += [f"_trace {t.get('trace_id')} · {OUTCOME_LABEL.get(t.get('outcome'), (t.get('outcome'),))[0]}_", ""]
    return "\n".join(lines)
