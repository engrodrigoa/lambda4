"""NF-e bounded agent (ADR 0015): one request in Portuguese -> one answer, with its fact pack, seal and trace.

    route (rules) -> fact pack (catalog over the gold + legal basis + stamp) -> narrative (LLM, guarded; template
    fallback) -> deterministic tables -> seal -> report; one row in ai.nfe_report and one in ai.nfe_agent_trace

Outcomes: `report`, `clarify` (unknown batch / key / month, ambiguous month, no facts), `refused` (stale or empty
gold, notices before verdicts), `delegated` (LC 214 / RTC questions belong to the LC 214 assistant),
`out_of_scope`. The CLI, the gate and (milestone 6) the auditor app call `answer()`.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from pipelines.nfe.agent import guards, render
from pipelines.nfe.agent import writer as W
from pipelines.nfe.agent.catalog import Gold
from pipelines.nfe.agent.factpack import Clarify, FactPack, Refused, build, gold_state
from pipelines.nfe.agent.legal import LegalSource
from pipelines.nfe.agent.router import route
from pipelines.nfe.agent.store import NullStore

ANSWERABLE = ("audit_batch", "explain_note", "indicator")
LLM_DOWN = ("unavailable", "timeout", "model_missing")
MAX_ATTEMPTS = 2                     # one regeneration with the violations, then the template (ADR 0015 §5)


def lc214_owner(text: str) -> str | None:
    """Whether the LC 214 assistant owns the request: a citation of the LC 214 -> law, a cClassTrib code -> rtc."""
    from pipelines.lc214.router import cclasstrib_mentions, parse_citations

    if any(c.foreign is None for c in parse_citations(text)):
        return "law"
    codes, _ = cclasstrib_mentions(text)
    return "rtc" if codes else None


@dataclass
class Result:
    request: str
    intent: str
    params: dict
    outcome: str
    reason: str | None = None
    detail: dict = field(default_factory=dict)
    pack: FactPack | None = None
    narrative: dict | None = None
    writer: str | None = None
    report_md: str | None = None
    seal: dict | None = None
    guard: dict | None = None
    attempts: list[W.Attempt] = field(default_factory=list)
    llm_enabled: bool = False
    model: str | None = None
    model_digest: str | None = None
    prompt_version: str = field(default_factory=W.prompt_version)
    report_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    trace_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    timings: dict = field(default_factory=dict)
    queries: list[dict] = field(default_factory=list)
    stored: bool = False

    @property
    def text(self) -> str:
        return self.report_md if self.outcome == "report" else message(self)

    def as_dict(self) -> dict:
        from pipelines.nfe.agent.factpack import jsonable

        return jsonable({"request": self.request, "intent": self.intent, "params": self.params,
                         "outcome": self.outcome, "reason": self.reason, "detail": self.detail,
                         "fact_pack_sha": self.pack.sha if self.pack else None, "writer": self.writer,
                         "seal": self.seal, "guard": self.guard, "narrative": self.narrative,
                         "attempts": [asdict(a) for a in self.attempts], "model": self.model,
                         "model_digest": self.model_digest, "prompt_version": self.prompt_version,
                         "report_id": self.report_id, "trace_id": self.trace_id, "timings": self.timings,
                         "stored": self.stored, "text": self.text})


def message(r: Result) -> str:
    """What the auditor reads when there is no report (pt-BR)."""
    d = r.detail
    if r.outcome == "clarify":
        months = ", ".join(render.month_label(m) for m in d.get("gold_months") or [])
        texts = {
            "empty_request": "Diga o que deseja: auditar um lote, explicar uma nota ou um indicador de risco.",
            "batch_not_named": "Qual lote? Informe o id (lote_…), o mês de emissão ou peça o último lote.",
            "note_key_missing": "Informe a chave de acesso da nota (44 caracteres).",
            "indicator_without_dimension": "Por qual dimensão? cClassTrib, emitente, regra ou UF.",
            "batch_not_in_gold": f"O lote {d.get('batch_id')} não está no gold.",
            "no_batch_in_gold": "Não há lote no gold.",
            "month_not_in_gold": f"Não há lote com emissão em {render.month_label(d.get('month'))}.",
            "month_has_many_batches": f"{render.month_label(d.get('month'))} tem mais de um lote: "
                                      + ", ".join(d.get("batches") or []) + ". Indique qual.",
            "note_not_in_gold": f"A chave {d.get('chave_acesso')} não está no gold.",
            "months_not_in_gold": "Não há dados no gold para "
                                  + ", ".join(render.month_label(m) for m in d.get("months") or []) + ".",
            "no_facts": "Não há fatos no gold para responder; nada foi inventado.",
        }
        text = texts.get(r.reason, "Preciso de mais detalhes para responder.")
        if months and r.reason in ("month_not_in_gold", "months_not_in_gold", "batch_not_in_gold"):
            text += f" Meses no gold: {months}."
        if d.get("batches_in_gold") and r.reason in ("batch_not_in_gold", "batch_not_named"):
            text += " Lotes no gold: " + ", ".join(d["batches_in_gold"]) + "."
        return text
    if r.outcome == "refused":
        return {
            "gold_stale": f"O gold está desatualizado: {d.get('pending_audit_runs')} execução(ões) de auditoria ainda "
                          "não consumida(s). Rode o passo gold da DAG nfe_audit e pergunte de novo.",
            "gold_empty": "Não há gold construído: rode a DAG nfe_audit.",
            "notice_needs_verdicts": "Minutas de notificação citam apenas achados procedentes, e os vereditos do "
                                     "auditor chegam no marco 6 (ADR 0016). Por ora, peça o relatório do lote.",
        }.get(r.reason, "Pedido recusado.")
    if r.outcome == "delegated":
        what = "da tabela cClassTrib" if r.intent == "rtc" else "da LC 214/2025"
        return f"Pergunta {what}: use o assistente LC 214 (chat lc214, porta 8502). Aqui respondo sobre NF-e auditadas."
    return ("Fora do escopo do auditor de NF-e. Posso auditar um lote, explicar uma nota (chave de acesso) ou montar "
            "um indicador de risco por cClassTrib, emitente, regra ou UF.")


def seal_of(pack: FactPack, final: guards.GuardResult) -> dict:
    reasons = [f"lote {b['batch_id']} não conferido ({', '.join(b['not_conferido']) or 'sem motivo'})"
               for b in pack.batches if not b["conferido"]]
    if not pack.stamp["rule_set_promoted"]:
        reasons.append(f"conjunto de regras {pack.stamp['rule_set_version']} não promovido")
    if not pack.batches:
        reasons.append("nenhum lote por trás do relatório")
    if final.numbers:
        reasons.append("narrativa com números sem fonte: " + ", ".join(final.numbers))
    if final.citations:
        reasons.append("narrativa cita dispositivos fora da base legal: " + ", ".join(final.citations))
    if final.rules:
        reasons.append("narrativa cita regras fora dos fatos: " + ", ".join(final.rules))
    if final.claims:
        reasons.append("narrativa contradiz os fatos: " + "; ".join(final.claims))
    return {"conferido": not reasons, "reasons": reasons}


def narrate(pack: FactPack, writer: W.LLMWriter | None) -> tuple[dict, str, list[W.Attempt]]:
    """(narrative, writer kind, LLM attempts): the model's guarded narrative, else the template's."""
    attempts: list[W.Attempt] = []
    if writer is not None:
        feedback = None
        for n in range(1, MAX_ATTEMPTS + 1):
            a = writer.write(pack, n, feedback)
            attempts.append(a)
            if a.error in LLM_DOWN:
                break
            if a.narrative is None:
                feedback = "uma resposta fora do formato JSON pedido"
                continue
            g = guards.check(render.narrative_text(a.narrative), pack, a.narrative)
            a.guard = g.as_dict()
            if g.ok:
                return a.narrative, "llm", attempts
            feedback = g.feedback()
    return render.template_narrative(pack), "template", attempts


def answer(request: str, *, gold: Gold, legal: LegalSource, writer: W.LLMWriter | None = None,
           store=None) -> Result:
    """`writer=None` or NFE_AGENT_LLM=off: template narrative. `store=None`: nothing persisted."""
    t0 = time.perf_counter()
    store = store or NullStore()
    log_start = len(gold.log)
    use_llm = writer is not None and W.llm_enabled()
    res = Result(request, "clarify", {}, "clarify", llm_enabled=use_llm)
    try:
        state = gold_state(gold)
    except Refused as exc:
        state, res.outcome, res.reason = None, "refused", exc.reason
    if state is not None:
        default_year = state["max_issue_date"].year if state.get("max_issue_date") else None
        r = route(request, default_year=default_year, lc214=lc214_owner)
        res.intent, res.params, res.reason = r.intent, dict(r.params), r.reason
        if r.intent in ANSWERABLE:
            try:
                res.pack = build(r.intent, r.params, gold, legal, state)
                res.outcome, res.reason, res.params = "report", None, res.pack.params
            except Clarify as exc:
                res.outcome, res.reason, res.detail = "clarify", exc.reason, exc.detail
            except Refused as exc:
                res.outcome, res.reason, res.detail = "refused", exc.reason, exc.detail
        else:
            res.outcome = {"draft_notice": "refused", "law": "delegated", "rtc": "delegated",
                           "clarify": "clarify"}.get(r.intent, "out_of_scope")
        if res.outcome == "clarify" and res.reason in ("month_not_in_gold", "months_not_in_gold",
                                                       "batch_not_in_gold", "batch_not_named"):
            res.detail = {**res.detail, "gold_months": [x["month"] for x in gold.run("gold_months")],
                          "batches_in_gold": [x["batch_id"] for x in gold.run("batches")]}
    t_catalog = time.perf_counter()

    t_llm = t_guard = t_catalog
    if res.pack is not None:
        narrative, kind, res.attempts = narrate(res.pack, writer if use_llm else None)
        t_llm = time.perf_counter()
        final = guards.check(render.narrative_text(narrative), res.pack, narrative)
        t_guard = time.perf_counter()
        res.narrative, res.writer, res.guard = narrative, kind, final.as_dict()
        res.seal = seal_of(res.pack, final)
        if use_llm:
            res.model, res.model_digest = writer.model, writer.digest
        res.report_md = render.report_md(res.pack, narrative, writer=kind, seal=res.seal,
                                         stamp_extra={"model": res.model if kind == "llm" else None,
                                                      "model_digest": res.model_digest if kind == "llm" else None,
                                                      "prompt_version": res.prompt_version})
    llm_ms = sum(a.ms for a in res.attempts)
    res.queries = [{"name": q.name, "params": q.params, "rows": q.rows, "ms": q.ms} for q in gold.log[log_start:]]
    res.timings = {"catalog_ms": round((t_catalog - t0) * 1000), "llm_ms": llm_ms,
                   "guard_ms": round((t_guard - t_llm) * 1000) if res.pack else 0,
                   "total_ms": round((time.perf_counter() - t0) * 1000)}
    res.stored = store.save(*rows(res))
    return res


def rows(res: Result) -> tuple[dict[str, Any], dict[str, Any]]:
    """(ai.nfe_report row, ai.nfe_agent_trace row)."""
    from pipelines.commons.ai.llm_usage import _run_context
    from pipelines.nfe.agent.factpack import jsonable

    pack = res.pack
    calls = [a.llm_call_id for a in res.attempts if a.llm_call_id]
    guard = res.guard or {}
    report = {"report_id": res.report_id, "request": res.request, "intent": res.intent,
              "params": jsonable(res.params), "outcome": res.outcome, "reason": res.reason,
              "fact_pack": pack.to_json() if pack else None, "fact_pack_sha": pack.sha if pack else None,
              "narrative": res.narrative, "report_md": res.text, "writer": res.writer,
              "conferido": res.seal["conferido"] if res.seal else None,
              "seal_reasons": res.seal["reasons"] if res.seal else [], "guards": res.guard,
              "model": res.model if res.writer == "llm" else None,
              "model_digest": res.model_digest if res.writer == "llm" else None,
              "prompt_version": res.prompt_version,
              "rule_set_version": pack.stamp["rule_set_version"] if pack else None,
              "trace_id": res.trace_id, "llm_call_ids": calls}
    ctx = _run_context()
    trace = {"trace_id": res.trace_id, "report_id": res.report_id, "request": res.request, "intent": res.intent,
             "outcome": res.outcome, "reason": res.reason, "fact_pack_sha": pack.sha if pack else None,
             "queries": jsonable(res.queries), "writer": res.writer,
             "attempts": jsonable([asdict(a) for a in res.attempts]),
             "prompt_tokens": sum(a.prompt_tokens or 0 for a in res.attempts) or None,
             "completion_tokens": sum(a.completion_tokens or 0 for a in res.attempts) or None,
             **res.timings, "numeros_sem_fonte": guard.get("numeros_sem_fonte", []),
             "citation_violations": guard.get("citacoes_fora_da_base", []),
             "rule_violations": guard.get("regras_fora_do_pack", []), "llm_enabled": res.llm_enabled,
             "model": res.model, "pipeline": ctx["pipeline"], "task_id": ctx["task_id"], "run_id": ctx["run_id"],
             "context": jsonable({"detail": res.detail, "dag_id": ctx["dag_id"], "attempt": ctx["attempt"]})}
    return report, trace
