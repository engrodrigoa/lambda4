"""NF-e rule catalog (ADR 0014): the draft catalog's shape, its references to the NT 2025.002 rule index, and the
index parser. No Spark, no PDF: the index CSV in the repository is the input."""
import datetime as dt
from pathlib import Path

import pytest
import yaml

from pipelines.nfe import silver_model as M
from pipelines.nfe.rules import nt_index

RULES_DIR = Path(nt_index.__file__).parent
CATALOG = yaml.safe_load((RULES_DIR / "catalog.yml").read_text(encoding="utf-8"))
INDEX = nt_index.read_index()
GENERATOR = (Path(M.__file__).parent / "simulator" / "gen_nfe.py").read_text(encoding="utf-8")

FIELDS = {"id", "version", "family", "level", "title", "title_pt", "check", "reads", "requires", "grade", "delta",
          "grounds", "nt_refs", "anomaly", "interpretation"}
SILVER_COLUMNS = ({c for c, _, _ in M.ITEM_COLUMNS} | {c for c, _, _ in M.NOTA_COLUMNS} | set(M.ITEM_NOTE_COLUMNS))


def test_catalog_header():
    assert CATALOG["catalog"] == "nfe-auditor-rules" and CATALOG["status"] == "draft"
    major, minor, patch = (int(x) for x in CATALOG["rule_set_version"].split("."))
    assert (major, minor, patch) >= (0, 1, 0)
    assert set(CATALOG["nt"]["versions"]) == {r["nt_version"] for r in INDEX}     # the index covers what is cited
    assert all(len(v["sha256"]) == 64 for v in CATALOG["nt"]["versions"].values())


@pytest.mark.parametrize("rule", CATALOG["rules"], ids=lambda r: r["id"])
def test_rule_shape(rule):
    assert FIELDS <= set(rule), FIELDS - set(rule)
    assert rule["grade"] in CATALOG["grades"]
    assert rule["level"] in {"L0", "L1", "L2"}
    assert (rule["grade"] == "review") == (rule["level"] == "L2")      # an L2 result is a suggestion, never a finding
    assert isinstance(rule["delta"], bool) and bool(rule.get("delta_rule")) == rule["delta"]
    assert rule["interpretation"] in {"to_validate", "validated", "retired"}
    if rule["interpretation"] == "validated":
        assert {"validated_by", "validated_on", "note"} <= set(rule)
    assert rule["anomaly"]["state"] in {"planted", "planned"}
    assert set(rule["requires"]) <= SILVER_COLUMNS, set(rule["requires"]) - SILVER_COLUMNS


def test_ids_and_anomaly_labels_are_unique():
    ids = [r["id"] for r in CATALOG["rules"]]
    labels = [r["anomaly"]["label"] for r in CATALOG["rules"]]
    assert len(ids) == len(set(ids)) and len(labels) == len(set(labels))


def test_planted_labels_exist_in_the_generator():
    planted = [r["anomaly"]["label"] for r in CATALOG["rules"] if r["anomaly"]["state"] == "planted"]
    assert planted and all(f'"{lb}"' in GENERATOR for lb in planted)


def test_nt_refs_point_at_the_index():
    index = {(r["rule"], r["nt_version"]) for r in INDEX}
    for rule in CATALOG["rules"]:
        for ref in rule["nt_refs"]:
            assert (ref["rule"], ref["read_in"]) in index, (rule["id"], ref["rule"])
            assert ref["relation"] in {"same", "partial"}
            assert ref["since"] is None or isinstance(ref["since"], dt.date)
            assert ref.get("basis")


def test_unenforced_nt_rules_have_no_since():
    """A rule the NT marks as future (UB16-10) cannot carry an enforcement date: that would turn every finding of it
    into an authorizer gap (ADR 0013 §3)."""
    future = {(r["rule"], r["nt_version"]) for r in INDEX if r["marked_future"] == "true"}
    for rule in CATALOG["rules"]:
        for ref in rule["nt_refs"]:
            if (ref["rule"], ref["read_in"]) in future:
                assert ref["since"] is None, (rule["id"], ref["rule"])


def test_index_rows_are_unique_and_paged():
    keys = [(r["rule"], r["nt_version"]) for r in INDEX]
    assert len(keys) == len(set(keys))
    assert all(r["page"].isdigit() and len(r["text_sha12"]) == 12 for r in INDEX)


SAMPLE = """\
                                                   Sumário
7.      Regras de Validação.......................................... 30
Página 29 / 94
7. Regras de Validação
Grupo UB. Informações dos tributos IBS / CBS
 Campo Modelo                     Regra de Validação                      Aplic. Msg      Descrição Erro
 UB14-20 55/65 Se cClassTrib for informado:                              Obrig. 1024 Rejeição: cClassTrib incompatível
                 - cClassTrib incompatível com CST
 UB16-10 55/65 Valor da Base de cálculo deve ser igual ao somatório       Obrig. 1104 Rejeição: Base difere
               Nota: Implementação Futura, aguardando orientação normativa.
                                                                               Página 41 / 94
Nota Fiscal Eletrônica - NF-e
 W35-10 55/65 O total da BC deverá ser a soma dos campos vBC              Obrig. 1076 Rejeição: Total da BC difere
8. Leiaute
Página 42 / 94
"""


def test_parser_reads_ids_codes_pages_and_future_marks():
    rows = nt_index.parse_rules(SAMPLE, "9.99")
    assert [(r["rule"], r["msg"], r["page"], r["marked_future"]) for r in rows] == [
        ("UB14-20", "1024", 41, False), ("UB16-10", "1104", 41, True), ("W35-10", "1076", 42, False)]
    assert rows[0]["group"].startswith("UB ") and rows[0]["model"] == "55/65"
    again = nt_index.parse_rules(SAMPLE.replace("incompatível com CST", "incompatível com o CST"), "9.99")
    assert again[0]["text_sha12"] != rows[0]["text_sha12"] and again[2]["text_sha12"] == rows[2]["text_sha12"]
