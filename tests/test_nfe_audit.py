"""NF-e audit engine, pure parts (milestone 3c): scope planning, supersede reason, authorizer gap, the reference as of a
version (IBS/CBS rows only, overlaps, merged windows), the re-audit windows of a new RTC version, coverage balance and
the findings gate's comparison. Spark parts: tests/spark/test_nfe_audit.py."""
import datetime as dt
from decimal import Decimal

import pytest

from pipelines.nfe import audit_model as A
from pipelines.nfe import audit_rules as AR
from pipelines.nfe import reference as R
from pipelines.nfe.contract import NfeLanding
from pipelines.nfe.gates import findings_truth as G
from pipelines.nfe.nfe06_audit import changed_windows, coverage_rows

RS = R.load_rule_set()
RULES = {r["id"]: r for r in RS["catalog"]["rules"]}
D = dt.date


# ------------------------------------------------------------------------------------------------- catalog x engine
def test_engine_judges_the_17_deterministic_rules_with_parameters_from_the_catalog():
    ids = [r["id"] for r in A.engine_rules(RS)]
    assert len(ids) == 17 and "S01" not in ids
    eng = A.engine_params(RS)
    assert set(eng["classification_gate"]) == {"A01", "A02", "A03"}
    assert set(eng["depends_on_classification"]) <= set(ids) - set(eng["classification_gate"])
    assert eng["model_dfe"]["55"] == "NF-e"
    assert RULES["C02"]["params"]["rate_types"]


def test_authorizer_gap_follows_nt_refs_same_since_and_model():
    assert A.authorizer_gap(RULES["A01"], D(2026, 1, 1), "55")
    assert not A.authorizer_gap(RULES["A01"], D(2025, 12, 31), "55")       # 2025 was the pilot (owner)
    assert not A.authorizer_gap(RULES["A01"], D(2026, 9, 1), "65")
    assert not A.authorizer_gap(RULES["A02"], D(2026, 9, 1), "55")         # relation partial
    assert not A.authorizer_gap(RULES["D01"], D(2026, 9, 1), "55")         # since null: never enforced
    assert not A.authorizer_gap(RULES["B01"], D(2026, 9, 1), "55")         # no NT counterpart
    meta = {m["rule_id"]: m for m in A.rule_meta_rows(RS)}
    assert meta["A05"]["nt_rule"].startswith("UB22-10,") and meta["A05"]["gap_since"] == D(2026, 1, 1)
    assert meta["B01"]["law_version"] == RS["catalog"]["law"]["law_version"] and meta["A01"]["law_version"] is None


def test_finding_id_is_deterministic_and_changes_with_versions_and_content():
    a = A.finding_id("K", 1, "C01", 1, "0.4.0", "sha", '{"x":"1"}', '{"x":"2"}')
    assert a == A.finding_id("K", 1, "C01", 1, "0.4.0", "sha", '{"x":"1"}', '{"x":"2"}')
    assert a != A.finding_id("K", 1, "C01", 1, "0.4.0", "sha2", '{"x":"1"}', '{"x":"2"}')
    assert a != A.finding_id("K", None, "C01", 1, "0.4.0", "sha", '{"x":"1"}', '{"x":"2"}')
    assert a != A.finding_id("K", 1, "C01", 1, "0.4.0", "sha", '{"x":"1"}', '{"x":"3"}')


# ------------------------------------------------------------------------------------------------- scope
def test_plan_scope_from_state():
    p = A.plan_scope(auditable={"b1": "r1"}, audited={}, last_rtc_seq=None, rtc_seq=2, last_rule_set=None,
                     rule_set_version="0.4.0")
    assert p == {"kinds": ["batch"], "batches": ["b1"], "rtc_since": None}
    p = A.plan_scope(auditable={"b1": "r1"}, audited={"b1": "r1"}, last_rtc_seq=2, rtc_seq=2, last_rule_set="0.4.0",
                     rule_set_version="0.4.0")
    assert p["kinds"] == []                                                # nothing pending: exit 99
    p = A.plan_scope(auditable={"b1": "r2", "b2": "r1"}, audited={"b1": "r1"}, last_rtc_seq=2, rtc_seq=3,
                     last_rule_set="0.4.0", rule_set_version="0.4.0")
    assert p == {"kinds": ["batch", "silver_reload", "rtc_version"], "batches": ["b2", "b1"], "rtc_since": 2}
    p = A.plan_scope(auditable={"b1": "r1", "b2": "r1"}, audited={"b1": "r1"}, last_rtc_seq=2, rtc_seq=3,
                     last_rule_set="0.3.0", rule_set_version="0.4.0")
    assert p == {"kinds": ["rule_set"], "batches": ["b1", "b2"], "rtc_since": None}
    assert A.plan_scope(auditable={"b1": "r1"}, audited={"b1": "r1"}, last_rtc_seq=2, rtc_seq=2,
                        last_rule_set="0.4.0", rule_set_version="0.4.0", full=True)["kinds"] == ["full"]


def test_supersede_reason_names_what_changed():
    old = {"rtc_seq": 2, "rule_set_version": "0.4.0", "rule_version": 1}
    assert A.supersede_reason(old, rtc_seq=3, rule_set_version="0.4.0", rule_version=1) == "rtc_version"
    assert A.supersede_reason(old, rtc_seq=2, rule_set_version="0.5.0", rule_version=1) == "rule_version"
    assert A.supersede_reason(old, rtc_seq=2, rule_set_version="0.4.0", rule_version=2) == "rule_version"
    assert A.supersede_reason(old, rtc_seq=2, rule_set_version="0.4.0", rule_version=None) == "silver_reload"


# ------------------------------------------------------------------------------------------------- reference
def _row(seq_from=1, seq_to=None, **kw):
    return {"_valid_from_seq": seq_from, "_valid_to_seq": seq_to, **kw}


def mirror(reducao=60.0, extra_classif=()):
    return {
        "tributo": [_row(tbto_id=2, tbto_sigla="CBS"), _row(tbto_id=3, tbto_sigla="IBSUF"),
                    _row(tbto_id=4, tbto_sigla="IBSMun"), _row(tbto_id=5, tbto_sigla="IS")],
        "tributo_situacao_tributaria": [_row(trst_id=1, trst_sitr_id=1, trst_tbto_id=2),
                                        _row(trst_id=2, trst_sitr_id=4, trst_tbto_id=2),
                                        _row(trst_id=3, trst_sitr_id=19, trst_tbto_id=5)],
        "situacao_tributaria": [_row(sitr_id=1, sitr_cd="000", sitr_ind_gred=0, sitr_ind_gdif=0,
                                     sitr_inicio_vigencia="2026-01-01", sitr_fim_vigencia=None),
                                _row(sitr_id=4, sitr_cd="200", sitr_ind_gred=1, sitr_ind_gdif=0,
                                     sitr_inicio_vigencia="2026-01-01", sitr_fim_vigencia=None),
                                _row(sitr_id=19, sitr_cd="000", sitr_ind_gred=0, sitr_ind_gdif=0,
                                     sitr_inicio_vigencia="2027-01-01", sitr_fim_vigencia=None)],
        "classificacao_tributaria": [
            _row(cltr_id=1, cltr_cd="000001", cltr_sitr_id=1, cltr_tipo_aliquota="Padrão",
                 cltr_inicio_vigencia="2026-01-01", cltr_fim_vigencia=None),
            _row(cltr_id=139, cltr_cd="000001", cltr_sitr_id=19, cltr_tipo_aliquota="Alíquotas Combinadas",
                 cltr_inicio_vigencia="2027-01-01", cltr_fim_vigencia=None),           # IS: not judged
            _row(cltr_id=49, cltr_cd="200038", cltr_sitr_id=4, cltr_tipo_aliquota="Padrão",
                 cltr_inicio_vigencia="2026-01-01", cltr_fim_vigencia=None), *extra_classif],
        "tipo_dfe": [_row(tpdf_id=2, tpdf_sigla="NF-e"), _row(tpdf_id=18, tpdf_sigla="Duimp")],
        "tipo_dfe_classificacao": [
            _row(tdcl_id=1, tdcl_cltr_id=1, tdcl_tpdf_id=2, tdcl_inicio_vigencia="2026-01-01"),
            _row(tdcl_id=2, tdcl_cltr_id=49, tdcl_tpdf_id=2, tdcl_inicio_vigencia="2026-01-01",
                 tdcl_fim_vigencia="2026-06-30"),
            _row(tdcl_id=3, tdcl_cltr_id=49, tdcl_tpdf_id=2, tdcl_inicio_vigencia="2026-07-01")],
        "percentual_reducao": [_row(pere_id=145, pere_cltr_id=49, pere_tbto_id=2, pere_valor=reducao,
                                    pere_inicio_vigencia="2026-01-01")],
        "ncm_aplicavel": [_row(ncma_id=101, ncma_ncm_cd="31", ncma_cltr_id=49, ncma_anxo_id=262,
                               ncma_inicio_vigencia="2026-01-01")],
        "excecao_ncm_aplicavel": [_row(encm_id=1, encm_ncma_id=101, encm_ncm_cd="3105",
                                       encm_inicio_vigencia="2026-01-01")],
        "anexo": [_row(anxo_id=262, anxo_numero="IX", anxo_numero_item="2", anxo_inicio_vigencia="2026-01-01")],
        "tratamento_classificacao": [_row(trcl_id=49, trcl_cltr_id=49, trcl_trtr_id=13)],
        "tratamento_tributario": [_row(trtr_id=13)],
        "aliquota_referencia": [_row(alre_id=1, alre_valor=0.9, alre_inicio_vigencia="2026-01-01",
                                     alre_fim_vigencia="2026-12-31", alre_tbto_id=2)],
    }


def test_reference_keeps_ibscbs_rows_only_and_merges_list_windows():
    ref = AR.build_reference(mirror(), 1, "sha", RS)
    assert [c["cltr_id"] for c in ref.classif] == [1, 49]                  # the IS row of 000001 is out
    assert ref.codes_ever == ["000001", "200038"]
    assert [(s["sitr_cd"], s["gred"]) for s in ref.sitr] == [("000", 0), ("200", 1)]
    dfe49 = [d for d in ref.dfe if d["cltr_id"] == 49]
    assert dfe49 == [{"cltr_id": 49, "sigla": "NF-e", "valid_from": D(2026, 1, 1), "valid_to": None}]   # joined
    assert ref.reductions[0]["tax"] == "cbs" and ref.reductions[0]["valor"] == Decimal("60.0")
    assert ref.rates == [{"tax": "cbs", "rate": Decimal("0.9000"), "valid_from": D(2026, 1, 1),
                          "valid_to": D(2026, 12, 31), "provision": "lc214:art.346"}]
    assert not any(ref.overlap.values())


def test_reference_as_of_a_version_and_overlaps():
    m = mirror()
    m["percentual_reducao"] = [_row(1, 2, pere_id=145, pere_cltr_id=49, pere_tbto_id=2, pere_valor=60.0,
                                    pere_inicio_vigencia="2026-01-01"),
                               _row(2, None, pere_id=145, pere_cltr_id=49, pere_tbto_id=2, pere_valor=50.0,
                                    pere_inicio_vigencia="2026-01-01")]
    assert AR.build_reference(m, 1, "s", RS).reductions[0]["valor"] == Decimal("60.0")
    assert AR.build_reference(m, 2, "s", RS).reductions[0]["valor"] == Decimal("50.0")
    dup = _row(cltr_id=50, cltr_cd="200038", cltr_sitr_id=4, cltr_tipo_aliquota="Padrão",
               cltr_inicio_vigencia="2026-06-01", cltr_fim_vigencia=None)
    assert AR.build_reference(mirror(extra_classif=[dup]), 1, "s", RS).overlap["classificacao_tributaria"] == \
        [("200038",)]


def test_merge_windows_and_overlaps_treat_the_end_date_as_the_last_valid_day():
    rows = [{"k": 1, "valid_from": D(2026, 1, 1), "valid_to": D(2026, 1, 1)},
            {"k": 1, "valid_from": D(2026, 1, 2), "valid_to": None}]
    assert AR.merge_windows(rows, ("k",)) == [{"k": 1, "valid_from": D(2026, 1, 1), "valid_to": None}]
    assert AR.overlaps(rows, ("k",)) == []
    rows[1]["valid_from"] = D(2026, 1, 1)
    assert AR.overlaps(rows, ("k",)) == [(1,)]


# ------------------------------------------------------------------------------------------------- RTC re-audit scope
def test_changed_windows_map_every_changed_row_to_codes_or_a_global_window():
    m = mirror()
    m["percentual_reducao"] = [_row(1, 2, pere_id=145, pere_cltr_id=49, pere_tbto_id=2, pere_valor=60.0,
                                    pere_inicio_vigencia="2026-01-01"),
                               _row(2, None, pere_id=145, pere_cltr_id=49, pere_tbto_id=2, pere_valor=50.0,
                                    pere_inicio_vigencia="2026-01-01")]
    m["anexo"] = [_row(1, 2, anxo_id=262, anxo_inicio_vigencia="2026-01-01"),
                  _row(2, None, anxo_id=262, anxo_inicio_vigencia="2026-01-01", anxo_fim_vigencia="2026-08-31")]
    codes, glob, counts = changed_windows(m, 1, 2)
    assert {(c["c_code"], c["c_from"], c["c_to"]) for c in codes} == {
        ("200038", D(2026, 1, 1), None), ("200038", D(2026, 1, 1), D(2026, 8, 31))}
    assert glob == [] and counts["percentual_reducao"] == 2 and counts["anexo"] == 2
    assert changed_windows(m, 2, 2)[2]["percentual_reducao"] == 0           # nothing after the last audit
    m["aliquota_referencia"].append(_row(2, None, alre_id=9, alre_valor=0.1, alre_inicio_vigencia="2027-01-01",
                                         alre_fim_vigencia=None, alre_tbto_id=3))
    _, glob, _ = changed_windows(m, 1, 2)
    assert glob == [{"g_from": D(2027, 1, 1), "g_to": None}]


def test_coverage_rows_balance_per_rule_and_month():
    grouped = [{"rule_id": r["id"], "_issue_month": 202609, "status": "pass", "reason": None,
                "count": 1 if r["id"] in A.NOTE_RULES else 3} for r in A.engine_rules(RS)]
    rows, bad = coverage_rows(grouped, {("item", 202609): 3, ("note", 202609): 1}, RS, run_id="r", scope="s",
                              rtc_seq=2, now=dt.datetime(2026, 12, 6))
    assert not bad and len(rows) == 17 and {r["unit"] for r in rows if r["rule_id"] == "E01"} == {"note"}
    grouped[0] = {**grouped[0], "count": 2}
    grouped.append({"rule_id": grouped[0]["rule_id"], "_issue_month": 202609, "status": "not_judged",
                    "reason": "missing_cclasstrib", "count": 2})
    rows, bad = coverage_rows(grouped, {("item", 202609): 3, ("note", 202609): 1}, RS, run_id="r", scope="s",
                              rtc_seq=2, now=dt.datetime(2026, 12, 6))
    assert len(bad) == 1 and rows[0]["not_judged_reasons"] == {"missing_cclasstrib": 2}


# ------------------------------------------------------------------------------------------------- gate
def test_gate_compare_counts_recall_false_positives_and_gap_mismatches():
    truth = [{"chave": "K1", "n_item": 1, "rule_id": "A01"}, {"chave": "K2", "n_item": None, "rule_id": "E01"},
             {"chave": "K3", "n_item": 2, "rule_id": "D01"}]
    notes = {k: {"dt_emissao": D(2026, 9, 1), "modelo": "55"} for k in ("K1", "K2", "K3")}
    found = [{"chave_acesso": "K1", "n_item": 1, "rule_id": "A01", "authorizer_gap": True, "rule_set_version": "0.4.0"},
             {"chave_acesso": "K2", "n_item": None, "rule_id": "E01", "authorizer_gap": True,
              "rule_set_version": "0.4.0"},
             {"chave_acesso": "K3", "n_item": 2, "rule_id": "D01", "authorizer_gap": False,
              "rule_set_version": "0.4.0"}]
    r = G.compare(truth, found, notes, RS)
    assert r["planted"] == r["found"] == 3 and not r["misses"] and not r["false_positives"]
    assert not r["gap_mismatches"] and not r["passed"]                     # 13 planted rules never exercised
    assert "C01" in r["unexercised"]
    r = G.compare(truth, found[:2] + [{**found[2], "authorizer_gap": True},
                                      {**found[0], "n_item": 3, "rule_id": "C01"}], notes, RS)
    assert r["by_rule"]["D01"]["gap_mismatches"] == 1 and r["by_rule"]["C01"]["false_positives"] == 1
    r = G.compare(truth[:1], found[:1], notes, RS)
    assert r["by_rule"]["A01"]["passed"] and not r["passed"]


def test_truth_reader_maps_labels_to_rules_and_legacy_files_to_item_1(tmp_path):
    nl = NfeLanding(tmp_path / "nfe")
    nl.truth.mkdir(parents=True)
    bid = "lote_x__0123456789ab"
    (nl.truth / f"{bid}.csv").write_text(
        "lote,arquivo,chave,anomalia\nlote_x,K1-procNFe.xml,K1,cclasstrib_incoerente\n"
        "lote_x,K2-procNFe.xml,K2,tot_cbs_divergente\nlote_x,K3-procNFe.xml,K3,duplicada\n", encoding="utf-8")
    rows = G.read_fiscal_truth(nl, bid, G.label_rules(RS))
    assert [(r["chave"], r["n_item"], r["rule_id"]) for r in rows] == [("K1", 1, "A03"), ("K2", None, "E01")]
    assert G.read_fiscal_truth(nl, "lote_y__0123456789ab", G.label_rules(RS)) is None


@pytest.mark.parametrize("label,rule", [("ncm_fora_lista", "B01"), ("devolucao_divergente", "F02"),
                                        ("cfop_cst_incoerente", "F01"), ("vbc_ibscbs_divergente", "E02")])
def test_every_planted_label_maps_to_its_rule(label, rule):
    assert G.label_rules(RS)[label] == rule
