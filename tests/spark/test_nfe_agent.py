"""NF-e bounded agent over a generated gold (milestone 5, ADR 0015): a batch goes through ingest, audit, gate and gold
on local Spark + Delta; DuckDB then reads those Delta folders (no Spark at question time) and the whole golden set
runs through `agent.answer()`, template pass and a fake LLM pass (a first narrative with an invented amount is
regenerated once; a model that never complies falls back to the template; a model down is a template report)."""
import json

import pytest

from pipelines.commons.task import EXIT_OK
from pipelines.lc214 import lc06_generate as gen
from pipelines.nfe import audit_model as A
from pipelines.nfe import gold_model as G
from pipelines.nfe import reference as R
from pipelines.nfe.agent import eval as E
from pipelines.nfe.agent import guards
from pipelines.nfe.agent.agent import answer
from pipelines.nfe.agent.catalog import Gold
from pipelines.nfe.agent.legal import StaticLegal
from pipelines.nfe.agent.writer import LLMWriter
from tests.spark.test_nfe_gold import Serve, _gold, _ready, env  # noqa: F401  (env is a fixture)

pytestmark = pytest.mark.spark

TABLES = [*G.TABLES, A.FINDING_TABLE, A.COVERAGE_TABLE, A.AUDIT_BATCH_TABLE, R.RULE_SET_TABLE, R.VERSION_TABLE,
          R.RULE_CATALOG_TABLE]
LEGAL = StaticLegal(texts={"lc214-2025:art-343": "Art. 343. Em 2026 o IBS é cobrado à alíquota de 0,1%.",
                           "lc214-2025:art-138": "Art. 138. Reduzem-se em 60% as alíquotas do IBS e da CBS."},
                    bridge={})
GOOD = {"sintese": "As tabelas mostram os achados.", "leituras": [], "postura": "Orientação aos emitentes."}
BAD = {"sintese": "O lote deve R$ 987.654,32 ao fisco (art. 999).", "leituras": [], "postura": "Fiscalização."}


class FakeLLM:
    """`script`: what to answer per call ('good' | 'bad' | 'json_broken'), cycling; `down`: Ollama refuses."""

    model = "fake:1"

    def __init__(self, script=("good",), down=False):
        self.script, self.down, self.calls = list(script), down, []

    def digest(self):
        if self.down:
            raise gen.LLMUnavailable("lc214_gen_llm_unavailable", "down")
        return "fakedigest01"

    def generate(self, system, prompt, schema, options):
        self.calls.append(prompt)
        kind = self.script[(len(self.calls) - 1) % len(self.script)]
        body = {"good": json.dumps(GOOD), "bad": json.dumps(BAD), "json_broken": '{"sintese": '}[kind]
        return {"model": self.model, "response": body, "prompt_eval_count": 1000, "eval_count": 100,
                "done_reason": "stop"}


def _locations(spark) -> dict[str, str]:
    return {t: spark.sql(f"DESCRIBE DETAIL {t}").first()["location"] for t in TABLES}


def test_agent_golden_set_on_a_generated_gold(env, spark, rtc_snapshot):  # noqa: F811
    nl, ctrl, quarantine = env
    _ready(spark, nl, ctrl, quarantine, rtc_snapshot)
    assert _gold(spark, ctrl, serve=Serve()) == EXIT_OK
    gold = Gold.from_locations(_locations(spark))

    # the whole golden set, template pass + fake LLM pass (every narrative accepted)
    rep = E.run_eval(gold, LEGAL, writer=LLMWriter(FakeLLM(("good",)), record=False))
    bad = [(c.pass_, c.case_id, c.failures) for c in rep.cases if not c.passed]
    assert bad == []
    assert rep.llm["available"] and rep.llm["accepted"] == rep.llm["reports"] > 0
    off = [c for c in rep.cases if c.pass_ == "llm_off" and c.outcome == "report"]
    assert off and all(c.writer == "template" and c.conferido for c in off)

    # an invented amount and article: regenerated once with the violations, then accepted
    llm = FakeLLM(("bad", "good"))
    res = answer("relatório do último lote", gold=gold, legal=LEGAL, writer=LLMWriter(llm, record=False))
    assert res.writer == "llm" and res.seal["conferido"]
    assert [a.guard["ok"] for a in res.attempts] == [False, True]
    assert "987.654,32" in res.attempts[0].guard["numeros_sem_fonte"]
    assert res.attempts[0].guard["citacoes_fora_da_base"] == ["art. 999"]
    assert "987.654,32" in llm.calls[1] and "conferidor automático" in llm.calls[1]

    # a model that never complies (or breaks the JSON) -> template; the seal is about data and numbers
    for script in (("bad",), ("json_broken",)):
        res = answer("relatório do último lote", gold=gold, legal=LEGAL, writer=LLMWriter(FakeLLM(script),
                                                                                           record=False))
        assert res.writer == "template" and len(res.attempts) == 2 and res.seal["conferido"]
        assert res.guard["ok"]

    # Ollama down: one attempt, template report; the gate warns and still gates the template pass
    res = answer("relatório do último lote", gold=gold, legal=LEGAL, writer=LLMWriter(FakeLLM(down=True),
                                                                                       record=False))
    assert res.writer == "template" and [a.error for a in res.attempts] == ["unavailable"]
    rep = E.run_eval(gold, LEGAL, writer=LLMWriter(FakeLLM(down=True), record=False), only=["batch_latest"])
    assert not rep.llm["available"] and all(c.passed for c in rep.cases)

    # the fact pack is the same for the same gold and request, and every table number is in it
    a = answer("relatório do último lote", gold=gold, legal=LEGAL)
    b = answer("relatório do último lote", gold=gold, legal=LEGAL)
    assert a.pack.sha == b.pack.sha
    nums, pcts = guards.pack_numbers(a.pack.body())
    assert guards.unsourced_numbers(a.report_md.split("Carimbo")[0], nums, pcts) == []
