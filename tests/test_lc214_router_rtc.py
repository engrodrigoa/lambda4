"""Route rtc of the LC 214 router (lambda4 ADR 0010): a cClassTrib code is read only when the table has it.

The false positives live here, not in the golden set: as golden cases they would be vector phrasings and enter the
retrieval metrics of lc05. The router is deterministic, so a unit test guards them as strongly.
"""
import pytest

from pipelines.lc214.router import Index, RtcEntry, RtcIndex, cclasstrib_mentions, route, wants_is

P = "lc214-2025:art-"
INDEX = Index([P + "6", P + "6:inc-II", P + "133", P + "412", P + "412:inc-I"])
RTC = RtcIndex([RtcEntry("410026", "IBSCBS", (P + "6",)), RtcEntry("410002", "IBSCBS", (P + "6:inc-II",)),
                RtcEntry("000001", "IBSCBS", ()), RtcEntry("000001", "IS", (P + "412:inc-I",)),
                RtcEntry("200032", "IBSCBS", (P + "133",))])


@pytest.mark.parametrize(("question", "intent", "codes", "anchors"), [
    ("O que é a cClassTrib 410026?", "lookup", ["410026"], [P + "6"]),
    ("explique a classificação tributária 410002", "lookup", ["410002"], [P + "6:inc-II"]),
    ("200032", "lookup", ["200032"], [P + "133"]),                       # a bare code of the table
    ("qual o cClassTrib 200032 de IBS e CBS?", "lookup", ["200032"], [P + "133"]),
    ("a 410026 permite crédito na doação?", "question", ["410026"], [P + "6"]),
    ("a 200032 vale para farmácia de manipulação e o art. 6º, II?", "question", ["200032"],
     [P + "133", P + "6:inc-II"]),                                       # bridge anchors + the cited provision
])
def test_a_code_of_the_table_takes_the_rtc_route(question, intent, codes, anchors):
    plan = route(question, INDEX, RTC)
    assert (plan.route, plan.intent, plan.codes, plan.anchors) == ("rtc", intent, codes, anchors)
    assert "cClassTrib" in plan.reason()


def test_imposto_seletivo_keeps_only_the_is_rows_of_a_code_in_both_groups():
    assert route("o que abrange a cClassTrib 000001 do Imposto Seletivo?", INDEX, RTC).anchors == [P + "412:inc-I"]
    assert route("o que é a cClassTrib 000001?", INDEX, RTC).anchors == [P + "412:inc-I"]   # IBSCBS row has none
    assert wants_is("e no imposto seletivo?") and not wants_is("IBS e CBS")


@pytest.mark.parametrize("question", [
    "vendi por R$ 410026, incide IBS?", "o CEP 200032 fica onde?", "Lei nº 200032 e o art. 6º?",
    "a nota 200032/2025 foi emitida?", "200032 reais de crédito", "NCM 200032 tem redução?",
    "o processo 410026 foi julgado?", "o protocolo 410026", "aplica-se 200032% de redução?",
    "o valor 1.200.032 incide?", "o código 999999 existe?",                # no keyword: an unknown number is not a code
])
def test_numbers_that_are_not_codes_keep_the_old_route(question):
    plan = route(question, INDEX, RTC)
    assert plan.route != "rtc" and not plan.codes and not plan.missing_codes


def test_a_code_named_after_a_keyword_that_the_table_lacks_asks_back():
    plan = route("qual o tratamento da cClassTrib 999999?", INDEX, RTC)
    assert (plan.route, plan.intent, plan.missing_codes) == ("clarify", "not_found", ["999999"])
    assert "999999 não existe na tabela oficial vigente" in plan.reason()


def test_a_missing_lc214_citation_still_asks_back():
    plan = route("a 200032 e o art. 600?", INDEX, RTC)
    assert plan.route == "clarify" and plan.missing == ["art. 600"]


def test_without_the_table_the_route_never_fires():
    assert route("o que é a cClassTrib 410026?", INDEX).route == "vector"
    assert route("o que diz o art. 6º, II?", INDEX, RTC).route == "sql"           # no code: as before ADR 0010


def test_mentions_report_spans_and_the_keyword():
    found, keyword = cclasstrib_mentions("A cClassTrib 410026 e a 200032")
    assert keyword and [c for c, _ in found] == ["410026", "200032"]
    assert cclasstrib_mentions("R$ 410026")[0] == []
