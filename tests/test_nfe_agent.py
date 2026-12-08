"""NF-e bounded agent, pure parts (milestone 5, ADR 0015): router, catalog validators, pt-BR formatting, guards,
fact pack hashing, writer reply parsing, the regenerate-then-template loop, seal, gate helpers, legal grounds and the
storage DDL (local Postgres, rolled back). The whole path over a generated gold is tests/spark/test_nfe_agent.py."""
import json
import os
from datetime import date, datetime
from decimal import Decimal

import pytest
import yaml

from pipelines.lc214 import lc06_generate as gen
from pipelines.nfe.agent import eval as E
from pipelines.nfe.agent import guards, render
from pipelines.nfe.agent import writer as W
from pipelines.nfe.agent.agent import Result, answer, lc214_owner, message, narrate, seal_of
from pipelines.nfe.agent.catalog import QUERIES, Gold, InvalidParam, V
from pipelines.nfe.agent.factpack import FactPack, canonical, jsonable
from pipelines.nfe.agent.legal import StaticLegal, ground_ids, ground_label, label_of, path_of
from pipelines.nfe.agent.router import months_in, route

KEY = "52261011368513000176550010000069421466451097"
BATCH = "lote_20261206T172935__ac73e58e8d47"


# --------------------------------------------------------------------------- router
@pytest.mark.parametrize("request_, intent, params", [
    (f"audite o lote {BATCH}", "audit_batch", {"batch_id": BATCH}),
    ("relatório do último lote", "audit_batch", {"latest": True}),
    ("audite o lote de outubro", "audit_batch", {"month": 202610}),
    ("audite o lote 09/2026", "audit_batch", {"month": 202609}),
    (f"explique a nota {KEY}", "explain_note", {"chave_acesso": KEY}),
    ("quanto de imposto em risco por cClassTrib em outubro de 2026?", "indicator",
     {"dimension": "cclasstrib", "months": [202610], "metric": "at_stake"}),
    ("quantos achados por regra em 2026-09?", "indicator",
     {"dimension": "rule_id", "months": [202609], "metric": "findings"}),
    ("maiores UFs em risco", "indicator", {"dimension": "emit_uf", "months": [], "metric": "at_stake"}),
    ("ranking dos emitentes com mais imposto em risco", "indicator",
     {"dimension": "emit_cnpj", "months": [], "metric": "at_stake"}),
    (f"prepare a notificação do lote {BATCH}", "draft_notice", {"batch_id": BATCH}),
])
def test_router_intents(request_, intent, params):
    r = route(request_, default_year=2026, lc214=lc214_owner)
    assert (r.intent, r.params) == (intent, params)


@pytest.mark.parametrize("request_, intent, reason", [
    ("", "clarify", "empty_request"),
    ("faça um resumo do lote", "clarify", "batch_not_named"),
    ("explique a nota do maior emitente", "clarify", "note_key_missing"),
    ("quanto de imposto em risco em outubro?", "clarify", "indicator_without_dimension"),
    ("o que diz o art. 343 da LC 214?", "law", "lc214_assistant"),
    ("o que é o cClassTrib 200038?", "rtc", "lc214_assistant"),
    ("qual a previsão do tempo?", "out_of_scope", "not_an_audit_request"),
])
def test_router_clarify_delegate_refuse(request_, intent, reason):
    r = route(request_, default_year=2026, lc214=lc214_owner)
    assert (r.intent, r.reason) == (intent, reason)


def test_months_in_every_form_once_in_order():
    assert months_in("de outubro de 2025, 11/2026, 2026-12 e 202601 e outubro", 2026) == [202510, 202611, 202612,
                                                                                         202601, 202610]
    assert months_in("março", None) == []                     # a bare month needs the gold's year
    assert months_in("R$ 1.234,56 em 31/12/2026", 2026) == []  # a date is not a month


# --------------------------------------------------------------------------- catalog
def test_catalog_validators_refuse_before_any_sql():
    g = Gold(con=None)                                         # never reached: validation comes first
    for name, params in [("batch_index", {"batch_id": "lote_x'; DROP TABLE t; --"}),
                         ("note_header", {"chave": "123"}),
                         ("batch_top_items", {"batch_id": BATCH, "limit": 10_000}),
                         ("indicator_total_emit_uf", {"months": list(range(202001, 202040))}),
                         ("rule_set", {"version": "1.0"}),
                         ("batch_index", {"batch_id": BATCH, "extra": 1})]:
        with pytest.raises(InvalidParam):
            g.run(name, **params)
    assert V["months"]([202610]) == [202610] and V["limit"](5) == 5
    with pytest.raises(InvalidParam):
        V["limit"](True)


def test_every_query_declares_the_parameters_its_sql_uses():
    import re

    for q in QUERIES.values():
        used = set(re.findall(r"\$([a-z_]+)", q.sql))
        assert used == set(q.params), q.name
        assert set(q.params) <= set(V), q.name


# --------------------------------------------------------------------------- pt-BR formatting
def test_formatters():
    assert render.num(25770) == "25.770" and render.num(Decimal("1234.5"), 2) == "1.234,50"
    assert render.brl(Decimal("971.91")) == "R$ 971,91" and render.brl(Decimal("-81.21")) == "-R$ 81,21"
    assert render.brl(Decimal("749782.155")) == "R$ 749.782,16"                       # half up
    assert render.pct(render.share(95, 8665)) == "1,1%" and render.share(1, 0) is None
    assert render.month_label(202603) == "março de 2026"
    assert render.months_label([202609, 202610, 202612]) == "setembro de 2026, outubro de 2026 e dezembro de 2026"
    assert render.cnpj("11368513000176") == "11.368.513/0001-76" and render.cnpj("123") == "123"
    assert render.day(date(2026, 10, 5)) == "05/10/2026"
    assert render.table(["a"], []) == "_(nenhuma linha)_" and "a\\|b" in render.table(["x"], [["a|b"]])


# --------------------------------------------------------------------------- guards
def test_number_candidates_read_both_conventions():
    assert guards.candidates("1.234") == {Decimal("1234"), Decimal("1.234")}
    assert guards.candidates("1.234,56") == {Decimal("1234.56")}
    assert guards.candidates("12,5") == {Decimal("12.5")} and guards.candidates("7") == {Decimal(7)}
    found = guards.text_numbers("B01 do emitente 11.368.513/0001-76: R$ 25,68 e 1,1%")
    assert [(f.token, f.percent) for f in found] == [("11368513000176", False), ("25,68", False), ("1,1", True)]


def test_pack_numbers_sources():
    body = {"d": date(2026, 10, 5), "m": 202610, "v": Decimal("-81.21"), "sha": "0d4b073da96db8d015e5",
            "key": KEY, "pid": "lc214-2025:art-138:par-2", "nt": "NT 2025.002", "finding_id": "77",
            "texto": "Art. 1 reduz em 60% o valor de R$ 500,00"}
    nums, pcts = guards.pack_numbers(body)
    assert {Decimal(x) for x in ("2026", "10", "5", "202610", "81.21", "-81.21", KEY, "138", "2", "214",
                                 "2025.002")} <= nums
    assert Decimal(73) not in nums and Decimal(77) not in nums          # hashes and finding ids are not sources
    assert Decimal(500) not in nums and pcts == {Decimal(60)}           # the law grounds percentages only
    assert guards.unsourced_numbers("reduz 60% e cobra R$ 500,00 em 05/10/2026", nums, pcts) == ["500,00"]


def test_citations_must_sit_in_the_legal_basis():
    basis = [{"path": path_of("lc214-2025:art-138:par-2")}, {"path": path_of("lc214-2025:art-343")}]
    text = "Ver art. 138, § 2º, o art. 138 e o art. 343, mas não o art. 138, § 3º nem o art. 10 da Lei 6.404."
    assert guards.citation_violations(text, basis) == ["art. 138, § 3"]


def test_rule_ids_outside_the_pack():
    assert guards.rule_violations("B01, E02 e F09; G01 não é regra", ["B01", "E02"]) == ["F09"]


# --------------------------------------------------------------------------- fact pack
def _pack(**over) -> FactPack:
    facts = {"dimension": "cclasstrib", "metric": "at_stake", "months": [202610], "months_named": True,
             "rows": [{"cclasstrib": "200038", "cst_ibscbs": "200", "findings": Decimal(20),
                       "gap_findings": Decimal(0), "delta_total": Decimal("971.91"), "at_stake": Decimal("971.91")}],
             "total": {"findings": Decimal(134), "gap_findings": Decimal(107), "delta_total": Decimal("-84.16"),
                       "at_stake": Decimal("971.91")}, "other_grounds": []}
    kw = dict(intent="indicator", params={"dimension": "cclasstrib", "months": [202610], "metric": "at_stake"},
              facts=facts, legal_basis=[{"id": "lc214-2025:art-138", "label": "art. 138",
                                         "path": path_of("lc214-2025:art-138"), "sources": ["200038"],
                                         "texto": "Art. 138 ...", "text_available": True}],
              rules=[], batches=[{"batch_id": BATCH, "conferido": True, "not_conferido": []}],
              stamp={"rule_set_version": "0.5.0", "rule_set_sha": "8e2583b57b50", "rule_set_promoted": True,
                     "rtc_seq": 2, "rtc_sha": "0d4b073da96d", "law_version": "688c11ab8f25", "law": "LC 214/2025",
                     "nt": "NT 2025.002", "gold_run_id": "manual__x", "gold_built_at": datetime(2026, 12, 7, 21, 24)})
    kw.update(over)
    return FactPack(**kw)


def test_fact_pack_canonical_hash():
    a, b = _pack(), _pack()
    assert a.sha == b.sha and len(a.sha) == 64
    assert canonical({"b": 1, "a": Decimal("1.50")}) == '{"a":"1.50","b":1}'
    assert jsonable({"d": date(2026, 1, 2), "t": (1, 2)}) == {"d": "2026-01-02", "t": [1, 2]}
    assert _pack(params={"dimension": "emit_uf", "months": [202610], "metric": "at_stake"}).sha != a.sha


def test_template_narrative_passes_its_own_guards():
    p = _pack()
    n = render.template_narrative(p)
    assert "200038" in n["sintese"] and "R$ 971,91" in n["sintese"]
    assert guards.check(render.narrative_text(n), p).ok


# --------------------------------------------------------------------------- writer and the narrate loop
def test_writer_parse():
    good = {"sintese": " ok ", "leituras": [{"chave": "B01", "texto": "t"}], "postura": "p"}
    assert W.parse(json.dumps(good))["sintese"] == "ok"
    assert W.parse('{"sintese": "x"') is None
    assert W.parse(json.dumps({**good, "leituras": [{"chave": 1}]})) is None
    assert W.parse(json.dumps({**good, "sintese": "  "})) is None
    assert len(W.prompt_version()) == 12


class FakeLLM:
    model = "fake:1"

    def __init__(self, replies, down=False):
        self.replies, self.down, self.prompts = list(replies), down, []

    def digest(self):
        if self.down:
            raise gen.LLMTimeout("lc214_gen_llm_timeout", "slow")
        return "d" * 12

    def generate(self, system, prompt, schema, options):
        self.prompts.append(prompt)
        return {"model": self.model, "response": self.replies.pop(0)}


def _reply(sintese):
    return json.dumps({"sintese": sintese, "leituras": [], "postura": "Orientação."})


def test_narrate_regenerates_once_then_falls_back():
    p = _pack()
    llm = FakeLLM([_reply("Risco de R$ 1.000.000,00."), _reply("Em outubro de 2026 o risco é R$ 971,91.")])
    n, kind, attempts = narrate(p, W.LLMWriter(llm, record=False))
    assert kind == "llm" and "971,91" in n["sintese"] and len(attempts) == 2
    assert "1.000.000,00" in llm.prompts[1]

    llm = FakeLLM([_reply("R$ 4.321,09"), "{broken"])
    n, kind, attempts = narrate(p, W.LLMWriter(llm, record=False))
    assert kind == "template" and [a.error for a in attempts] == [None, "invalid_json"]

    n, kind, attempts = narrate(p, W.LLMWriter(FakeLLM([], down=True), record=False))
    assert kind == "template" and [a.error for a in attempts] == ["timeout"]


def test_seal_reasons():
    ok = guards.GuardResult()
    assert seal_of(_pack(), ok) == {"conferido": True, "reasons": []}
    p = _pack(batches=[{"batch_id": BATCH, "conferido": False, "not_conferido": ["gold_reconciled"]}])
    p.stamp["rule_set_promoted"] = False
    s = seal_of(p, guards.GuardResult(numbers=["5,00"]))
    assert not s["conferido"] and len(s["reasons"]) == 3


# --------------------------------------------------------------------------- answer() without a lake
class FakeGold:
    def __init__(self, state, rows=None):
        self.state, self.rows, self.log = state, rows or {}, []

    def one(self, name, **params):
        if name == "gold_state":
            return self.state
        rows = self.run(name, **params)
        return rows[0] if rows else None

    def run(self, name, **params):
        return self.rows.get(name, [])


def test_answer_refuses_a_stale_or_empty_gold_and_never_builds_facts():
    stale = FakeGold({"pending_audit_runs": 2, "max_issue_date": date(2026, 12, 5)})
    res = answer("relatório do último lote", gold=stale, legal=StaticLegal())
    assert (res.outcome, res.reason, res.pack) == ("refused", "gold_stale", None)
    assert "2 execução" in res.text
    res = answer("relatório do último lote", gold=FakeGold(None), legal=StaticLegal())
    assert (res.outcome, res.reason) == ("refused", "gold_empty")
    res = answer("qual a previsão do tempo?", gold=stale, legal=StaticLegal())
    assert res.outcome == "out_of_scope" and "Fora do escopo" in res.text


def test_clarify_messages_name_what_was_not_found():
    r = Result("x", "audit_batch", {}, "clarify", reason="month_has_many_batches",
               detail={"month": 202610, "batches": ["lote_a__000000000000", "lote_b__000000000000"]})
    assert "outubro de 2026" in message(r) and "lote_b__000000000000" in message(r)


# --------------------------------------------------------------------------- legal grounds
def test_legal_grounds():
    assert ground_ids(["lc214:art.343", "lc214:art.65-67", "lc214:art.343", "rtc:X", "nt:W35-10"]) == [
        "lc214-2025:art-343", "lc214-2025:art-65", "lc214-2025:art-66", "lc214-2025:art-67"]
    assert ground_label("lc214:art.343") is None and "UB16-10" in ground_label("nt:UB16-10")
    assert label_of("lc214-2025:art-11:par-unico:inc-VIII:ali-a") == "art. 11, parágrafo único, inciso VIII, alínea a"
    assert StaticLegal(texts={"a": "t"}).provisions(["a", "b"]) == {"a": "t"}


# --------------------------------------------------------------------------- golden set and gate helpers
def test_golden_set_is_well_formed():
    g = E.load_golden()
    ids = [c["id"] for c in g["cases"]]
    assert len(ids) == len(set(ids)) >= 20
    outcomes = {"report", "clarify", "refused", "delegated", "out_of_scope"}
    assert all(c["expect"]["outcome"] in outcomes for c in g["cases"])
    for c in g["cases"]:                                        # slot-free requests route as labelled
        if "{" not in c["request"] and c["expect"]["outcome"] != "report":
            assert route(c["request"], default_year=2026, lc214=lc214_owner).intent == c["expect"]["intent"], c["id"]


def test_slots_fill_typed_values_and_text():
    gold = FakeGold({}, {"slot_batch_latest": [{"value": BATCH}], "slot_month_single_batch": [{"value": 202610}],
                         "gold_months": [{"month": 202609}, {"month": 202610}]})
    cache = {}
    assert E.fill({"m": ["{month_single_batch}"], "all": "{gold_months}", "b": "{batch_latest}"}, gold, cache) == {
        "m": [202610], "all": [202609, 202610], "b": BATCH}
    assert E.fill("lote de {month_text:month_single_batch} ({month_num:month_single_batch})", gold, cache) == \
        "lote de outubro de 2026 (10/2026)"
    with pytest.raises(E.SlotMissing):
        E.fill("{note_with:B01}", gold, cache)


def test_acceptance_against_the_baseline(tmp_path):
    rep = E.EvalReport("r", llm={"available": True, "model": "m", "prompt_version": "p", "digest": "d",
                                 "reports": 10, "accepted": 8})
    assert E.acceptance_verdict(rep, {"baselines": {}})[0] == "missing"
    path = tmp_path / "b.yml"
    base = E.write_baseline(rep, path)
    assert yaml.safe_load(path.read_text())["baselines"]["m|p"]["acceptance"] == 0.8
    rep.llm["accepted"] = 7
    assert E.acceptance_verdict(rep, base)[0] == "pass"            # one case of tolerance
    rep.llm["accepted"] = 6
    assert E.acceptance_verdict(rep, base)[0] == "fail"
    assert E.acceptance_verdict(E.EvalReport("r", llm={"available": False, "reason": "x"}), base)[0] == "skipped"


# --------------------------------------------------------------------------- storage (local Postgres, rolled back)
@pytest.fixture
def pg():
    if os.getenv("LC214_TEST_DSN") == "":
        pytest.skip("database tests off")
    psycopg = pytest.importorskip("psycopg")
    from pipelines.commons.settings import get_settings

    try:
        conn = psycopg.connect(get_settings().pg_dsn, autocommit=False, connect_timeout=3)
    except Exception as exc:  # noqa: BLE001 - no local Postgres: the unit suite still runs
        pytest.skip(f"no Postgres: {exc}")
    yield conn
    conn.rollback()
    conn.close()


def test_store_writes_report_trace_and_eval_rows(pg):
    from pipelines.nfe.agent import store
    from pipelines.nfe.agent.agent import rows

    res = Result("relatório", "indicator", {"months": [202610]}, "report", pack=_pack(),
                 narrative={"sintese": "s", "leituras": [], "postura": ""}, writer="template",
                 report_md="# r", seal={"conferido": True, "reasons": []}, guard=guards.GuardResult().as_dict(),
                 timings={"catalog_ms": 1, "llm_ms": 0, "guard_ms": 0, "total_ms": 2})
    assert store.PgStore(pg).save(*rows(res))
    rep = E.EvalReport("eval-test", cases=[E.CaseResult("c1", "llm_off", "q", {"routing": []}, "indicator",
                                                        "report", "template", True, res.pack.sha, res.trace_id)])
    E.store_eval(pg, rep)
    with pg.cursor() as cur:
        cur.execute("SELECT r.fact_pack_sha, r.fact_pack->'stamp'->>'rule_set_version', t.total_ms, e.passed "
                    "FROM ai.nfe_report r JOIN ai.nfe_agent_trace t USING (trace_id) "
                    "JOIN ai.nfe_agent_eval e ON e.trace_id = r.trace_id WHERE r.report_id = %s", (res.report_id,))
        assert cur.fetchone() == (res.pack.sha, "0.5.0", 2, True)


def test_claims_that_contradict_a_rules_facts():
    p = _pack(intent="audit_batch", facts={"rules": [
        {"rule_id": "B01", "gap_findings": Decimal(0), "at_stake": Decimal("971.91")},
        {"rule_id": "E02", "gap_findings": Decimal(25), "at_stake": Decimal(0)},
        {"rule_id": "F02", "gap_findings": Decimal(0), "at_stake": Decimal(0)}]})
    narrative = {"sintese": "", "postura": "", "leituras": [
        {"chave": "B01", "texto": "6 itens, imposto em risco de R$ 971,91; sem lacuna do autorizador."},
        {"chave": "E02", "texto": "25 ocorrências na lacuna do autorizador, sem imposto em risco."},
        {"chave": "F02", "texto": "Devoluções com lacuna do autorizador e imposto em risco."},
        {"chave": "item 2", "texto": "lacuna"}]}
    assert guards.claim_violations(narrative, p) == ["F02 não tem achados na lacuna do autorizador",
                                                     "F02 não tem imposto em risco"]
    assert not guards.check("", p, narrative).ok and "contradizem" in guards.check("", p, narrative).feedback()
