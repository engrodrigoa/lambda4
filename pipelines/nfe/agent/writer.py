"""NF-e agent narrative writer (ADR 0015 §4): the LLM writes words over the fact pack; the template is the fallback.

The model sees the fact pack as pt-BR text (the same formatting as the tables, so it can copy every number as it
will be checked), the legal basis with the provisions' text, and a JSON schema (`sintese`, `leituras`, `postura`).
It runs through the LC 214 generator's Ollama client (timeouts, unavailable vs. busy), temperature 0, fixed seed,
and every call is recorded in `ai.llm_call` (app `nfe_agent`).

    NFE_AGENT_LLM=off          kill switch: the template narrative only
    NFE_AGENT_MODEL            default LC214_GEN_MODEL (ADR 0008)
    NFE_AGENT_TIMEOUT_S        per call (default 1200: a warm batch report takes up to ~510 s, the first call also
                               loads the model; 600 s was exceeded in the pilot)
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from typing import Any

from pipelines.nfe.agent import render

USAGE_APP = "nfe_agent"
SEED = int(os.getenv("NFE_AGENT_SEED", "42"))
NUM_CTX = int(os.getenv("NFE_AGENT_NUM_CTX", "8192"))
NUM_PREDICT = int(os.getenv("NFE_AGENT_NUM_PREDICT", "1200"))
LEGAL_CHARS = 350                     # per provision in the prompt (the report keeps the full excerpt)
LEGAL_BUDGET = 3000                   # all provision texts in the prompt

SYSTEM = """Você é o assistente de um auditor fiscal da Receita Estadual. Escreve, em português do Brasil, a parte
narrativa de um relatório sobre NF-e auditadas contra a tabela cClassTrib (RTC) e a Lei Complementar nº 214/2025.

Regras obrigatórias:
1. Use somente os FATOS fornecidos. Não calcule, não arredonde e não estime: copie cada número exatamente como está
   nos fatos (por exemplo "R$ 971,91", "2.794", "1,1%").
2. Cite dispositivos da LC 214/2025 somente se estiverem na BASE LEGAL fornecida, no formato "art. 138" ou
   "art. 138, § 2º". Nunca cite outro dispositivo ou outra lei.
3. Mencione regras apenas pelos códigos que aparecem nos fatos (como B01, E02).
4. As tabelas do relatório já mostram os números; a narrativa interpreta: o que se destaca, o que significa e o que
   não foi julgado.
5. "Lacuna do autorizador" = achado que o autorizador da SEFAZ deveria ter rejeitado: mencione-a numa regra só se a
   coluna "Lacuna do autorizador" dela for maior que zero. "Em risco" = imposto a maior devido em notas autorizadas:
   só para regras com imposto em risco maior que zero. Interpretação "a validar" = regra ainda não validada pelo
   auditor.
6. A postura é apenas sugestão (orientação, autorregularização ou fiscalização de campo); quem decide é o auditor.
7. Seja objetivo: síntese com até 5 frases; uma leitura por regra ou achado relevante (no máximo 8); postura em até
   3 frases."""

PROMPT = """FATOS ({intent}):
{facts}

BASE LEGAL (trechos da LC 214/2025):
{legal}

Escreva a narrativa em JSON com os campos sintese, leituras (lista de {{chave, texto}}, chave = código da regra ou
do item) e postura."""

RETRY_NOTE = """

A versão anterior foi rejeitada pelo conferidor automático por conter {feedback}. Reescreva usando somente números,
dispositivos e regras que estão nos fatos e na base legal."""

SCHEMA = {
    "type": "object",
    "properties": {
        "sintese": {"type": "string"},
        "leituras": {"type": "array", "items": {"type": "object", "properties": {
            "chave": {"type": "string"}, "texto": {"type": "string"}}, "required": ["chave", "texto"]}},
        "postura": {"type": "string"},
    },
    "required": ["sintese", "leituras", "postura"],
}


PROMPT_REVISION = "3"                 # bump when facts_text / legal_text change what the model reads


def prompt_version() -> str:
    body = json.dumps([PROMPT_REVISION, SYSTEM, PROMPT, RETRY_NOTE, SCHEMA, render.TITLES, LEGAL_CHARS, LEGAL_BUDGET],
                      ensure_ascii=False)
    return hashlib.md5(body.encode()).hexdigest()[:12]


def llm_enabled() -> bool:
    return os.getenv("NFE_AGENT_LLM", "on").strip().lower() not in ("0", "off", "false", "no")


def model_name() -> str:
    from pipelines.lc214 import lc06_generate as gen

    return os.getenv("NFE_AGENT_MODEL", gen.GEN_MODEL)


def options() -> dict:
    return {"temperature": 0, "seed": SEED, "num_ctx": NUM_CTX, "num_predict": NUM_PREDICT}


def facts_text(pack) -> str:
    """The fact pack for the model: the report's tables (pt-BR numbers) plus what only the narrative needs."""
    parts = [f"{title}\n{md}" for title, md in render.tables(pack) if title != "Base legal"]
    f = pack.facts
    if pack.intent == "audit_batch" and f.get("coverage"):
        parts.append("Cobertura da execução de auditoria (todas as regras):\n" + render.table(
            ["Regra", "No escopo", "Avaliados", "Reprovados", "Não julgados"],
            [[c["rule_id"], render.num(c["in_scope"]), render.num(c["evaluated"]), render.num(c["failed"]),
              render.num(c["not_judged"])] for c in f["coverage"]]))
    seal = [f"{b['batch_id']}: {'conferido' if b['conferido'] else 'não conferido ' + str(b['not_conferido'])}"
            for b in pack.batches]
    parts.append("Lotes: " + "; ".join(seal))
    return "\n\n".join(parts)


def legal_text(pack) -> str:
    """Each provision's text cut to LEGAL_CHARS, within LEGAL_BUDGET for all; past the budget, the label only (the
    provision stays in the legal basis, so citing it is still valid). Keeps the prompt of a batch report small on
    this CPU (F01 alone brings fourteen articles)."""
    lines, used = [], 0
    for b in pack.legal_basis:
        text = b.get("texto")
        if text and used < LEGAL_BUDGET:
            text = text if len(text) <= LEGAL_CHARS else text[:LEGAL_CHARS].rsplit(" ", 1)[0] + " […]"
            used += len(text)
            lines.append(f"- {b['label']} (origem: {', '.join(b['sources'])}): {text}")
        else:
            lines.append(f"- {b['label']} (origem: {', '.join(b['sources'])})")
    lines += [f"- {g['label']} (origem: {', '.join(g['sources'])})" for g in pack.facts.get("other_grounds", [])]
    return "\n".join(lines) or "(nenhum dispositivo)"


def build_prompt(pack, feedback: str | None = None) -> str:
    text = PROMPT.format(intent=pack.intent, facts=facts_text(pack), legal=legal_text(pack))
    return text + (RETRY_NOTE.format(feedback=feedback) if feedback else "")


def parse(raw: str | None) -> dict | None:
    """The model's JSON when it holds the schema; None otherwise (cut reply, wrong shape)."""
    try:
        d = json.loads(raw or "")
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(d, dict) or not isinstance(d.get("sintese"), str) or not isinstance(d.get("postura"), str):
        return None
    leituras = d.get("leituras")
    if not isinstance(leituras, list) or not all(isinstance(x, dict) and isinstance(x.get("chave"), str)
                                                 and isinstance(x.get("texto"), str) for x in leituras):
        return None
    if not d["sintese"].strip():
        return None
    return {"sintese": d["sintese"].strip(), "leituras": [{"chave": x["chave"], "texto": x["texto"]} for x in leituras],
            "postura": d["postura"].strip()}


@dataclass
class Attempt:
    n: int
    narrative: dict | None = None
    error: str | None = None            # unavailable | timeout | invalid_json | model_missing
    guard: dict | None = None
    llm_call_id: str | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    ms: int = 0


@dataclass
class LLMWriter:
    """Wraps an `lc06_generate.LLM` (OllamaClient in production, a fake in tests)."""
    llm: Any
    record: bool = True
    digest: str | None = None

    @classmethod
    def ollama(cls) -> LLMWriter:
        from pipelines.lc214 import lc06_generate as gen

        return cls(gen.OllamaClient(model=model_name(), timeout=int(os.getenv("NFE_AGENT_TIMEOUT_S", "1200"))))

    @property
    def model(self) -> str:
        return self.llm.model

    def write(self, pack, n: int, feedback: str | None = None) -> Attempt:
        from pipelines.commons.ai import llm_usage
        from pipelines.lc214 import lc06_generate as gen

        a = Attempt(n)
        prompt = build_prompt(pack, feedback)
        t0 = time.perf_counter()
        try:
            if self.digest is None:
                self.digest = self.llm.digest()
            resp = self.llm.generate(SYSTEM, prompt, SCHEMA, options())
        except gen.LLMTimeout:
            a.error = "timeout"
        except gen.LLMUnavailable:
            a.error = "unavailable"
        except gen.GenError as exc:
            a.error = exc.event.removeprefix("lc214_gen_")
        a.ms = round((time.perf_counter() - t0) * 1000)
        if a.error:
            return a
        call = llm_usage.from_ollama(resp, app=USAGE_APP, model=self.model, prompt=prompt, system=SYSTEM,
                                     latency_s=a.ms / 1000, model_digest=self.digest, route=pack.intent,
                                     num_ctx=NUM_CTX, tags={"attempt": n, "fact_pack_sha": pack.sha,
                                                            "prompt_version": prompt_version()})
        if self.record:
            llm_usage.record_llm_call(call)
        a.llm_call_id, a.prompt_tokens, a.completion_tokens = call.call_id, call.prompt_tokens, call.completion_tokens
        a.narrative = parse(resp.get("response"))
        if a.narrative is None:
            a.error = "invalid_json"
        return a
