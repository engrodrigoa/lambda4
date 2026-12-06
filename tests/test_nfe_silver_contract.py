"""NF-e milestone 2 without Spark: the generator's data anomalies, the parse schema derived from the contract, and the
ground-truth gate's expectations."""
import csv
import hashlib
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import key_dv, key_valid
from pipelines.nfe.gates.silver_truth import compare, expected_outcomes
from tests.test_nfe_ingest import generate

NS = {"n": "http://www.portalfiscal.inf.br/nfe"}


@pytest.fixture(scope="module")
def pair(tmp_path_factory):
    """Same seed with and without data anomalies."""
    root = tmp_path_factory.mktemp("anom")
    generate(root / "clean" / "lote_001", "--sujo", "--cancel-rate", "0.1", n=60, seed=7, truth=root / "clean_t")
    generate(root / "dirty" / "lote_001", "--sujo", "--cancel-rate", "0.1", "--data-anomaly-rate", "0.3", n=60,
             seed=7, truth=root / "dirty_t")
    truth = next((root / "dirty_t").glob("*.csv"))
    with truth.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return root / "clean" / "lote_001", root / "dirty" / "lote_001", rows


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def test_data_anomalies_leave_the_other_notes_untouched(pair):
    clean, dirty, rows = pair
    touched = {r["arquivo"] for r in rows if r["anomalia"] in M.NOTE_REASONS + M.EVENT_REASONS}
    same = [p.name for p in clean.glob("*.xml") if (dirty / p.name).exists() and p.name not in touched]
    assert len(same) > 40
    assert all(_sha(clean / n) == _sha(dirty / n) for n in same)


def test_each_data_anomaly_is_what_its_label_says(pair):
    _, dirty, rows = pair
    by = {}
    for r in rows:
        by.setdefault(r["anomalia"], []).append(r)
    assert {"chave_invalida", "chave_divergente_protocolo", "nao_autorizada", "cnpj_emitente_invalido",
            "chave_conflitante", "evento_sem_nota"} <= set(by)
    notes = {p.name for p in dirty.glob("*-procNFe*.xml")}
    for r in by["chave_invalida"]:
        assert len(r["chave"]) == 44 and not key_valid(r["chave"]) and r["arquivo"] in notes
    for r in by["chave_divergente_protocolo"]:
        root = ET.fromstring((dirty / r["arquivo"]).read_bytes())
        idk = root.find("n:NFe/n:infNFe", NS).get("Id")[3:]
        assert idk == r["chave"] != root.find("n:protNFe/n:infProt/n:chNFe", NS).text
    for r in by["nao_autorizada"]:
        root = ET.fromstring((dirty / r["arquivo"]).read_bytes())
        assert root.find("n:protNFe/n:infProt/n:cStat", NS).text == "302"
    for r in by["cnpj_emitente_invalido"]:
        cnpj = ET.fromstring((dirty / r["arquivo"]).read_bytes()).find("n:NFe/n:infNFe/n:emit/n:CNPJ", NS).text
        assert cnpj[13] != key_dv(cnpj[:13]) or cnpj[12] != key_dv(cnpj[:12])
    conflicts = {}
    for r in by["chave_conflitante"]:
        conflicts.setdefault(r["chave"], set()).add(_sha(dirty / r["arquivo"]))
    assert conflicts and all(len(s) == 2 for s in conflicts.values())
    for r in by["evento_sem_nota"]:
        assert key_valid(r["chave"]) and not list(dirty.glob(f"{r['chave']}-procNFe*.xml"))


def test_parse_schema_is_derived_from_the_column_specs():
    schema = M.note_parse_schema()
    nfe = schema["NFe"].dataType["infNFe"].dataType
    assert nfe["det"].dataType.typeName() == "array"                       # repeats, even with one item
    assert nfe["ide"].dataType["NFref"].dataType.typeName() == "array"
    item = nfe["det"].dataType.elementType
    assert item["imposto"].dataType["IBSCBS"].dataType["gIBSCBS"].dataType["gCBS"].dataType["gRed"]
    assert "_corrupt_record" in schema.fieldNames()
    for spec in (M.NOTA_COLUMNS, M.ITEM_COLUMNS, M.EVENTO_COLUMNS):
        names = [c for c, _, _ in spec]
        assert len(names) == len(set(names))
    item_cols = {c for c, _, _ in M.ITEM_COLUMNS}
    assert not item_cols & set(M.ITEM_NOTE_COLUMNS)                         # note columns copied onto items
    ev = M.event_parse_schema()
    assert ev["retEvento"].dataType["infEvento"].dataType["cStat"]


def test_gate_expectations_follow_the_rule_order():
    truth = [
        {"file_name": "a.xml", "chave": "A", "anomaly": "xml_corrompido"},
        {"file_name": "a.xml", "chave": "A", "anomaly": "tot_cbs_divergente"},
        {"file_name": "a-reenvio1.xml", "chave": "A", "anomaly": "duplicada"},
        {"file_name": "b.xml", "chave": "B", "anomaly": "vbc_ibscbs_divergente"},
        {"file_name": "b-reenvio2.xml", "chave": "B", "anomaly": "duplicada"},
        {"file_name": "c_ev.xml", "chave": "C", "anomaly": "cancelada"},
        {"file_name": "z_ev.xml", "chave": "Z", "anomaly": "evento_sem_nota"},
    ]
    files = {"a.xml": "nfe", "a-reenvio1.xml": "nfe", "b.xml": "nfe", "b-reenvio2.xml": "nfe", "c.xml": "nfe",
             "c_ev.xml": "evento", "z_ev.xml": "evento"}
    exp = expected_outcomes(truth, files)
    assert exp == {"a.xml": ("quarantine", "xml_corrompido"), "a-reenvio1.xml": ("quarantine", "xml_corrompido"),
                   "b.xml": ("nota", None), "b-reenvio2.xml": ("resend", None), "c.xml": ("nota", None),
                   "c_ev.xml": ("evento", None), "z_ev.xml": ("quarantine", "evento_sem_nota")}

    actual = dict(exp)
    assert compare(exp, actual)["passed"]
    actual["b.xml"] = ("quarantine", "nao_autorizada")                     # a fiscal defect refused at entry
    actual["z_ev.xml"] = ("evento", None)                                   # an orphan event let through
    r = compare(exp, actual)
    assert not r["passed"] and [f["file"] for f in r["false_positives"]] == ["b.xml"]
    assert [m["file"] for m in r["misses"]] == ["z_ev.xml"]
    assert r["planted"]["evento_sem_nota"] == 1 and "evento_sem_nota" not in r["caught"]
