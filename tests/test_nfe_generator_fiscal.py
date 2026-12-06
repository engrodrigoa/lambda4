"""Simulator, milestone 3b: fiscal anomalies (one per catalog rule, on the item they were planted on), import notes and
returns of notes of the same batch. Each new option has its own random generator, so the notes of the original
sorteio never change: that is the first thing checked."""
import csv
import hashlib
import json
import xml.etree.ElementTree as ET
from collections import Counter
from decimal import Decimal as D
from pathlib import Path

import pytest

from pipelines.nfe import reference as R
from tests.test_nfe_ingest import generate

NS = {"n": "http://www.portalfiscal.inf.br/nfe"}
NEW = ("--fiscal-anomaly-rate", "0.12", "--import-rate", "0.06", "--return-rate", "0.06")
NOTE_LEVEL = {"tot_cbs_divergente", "vbc_ibscbs_divergente"}


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    root = tmp_path_factory.mktemp("fiscal")
    generate(root / "off", "--sujo", n=400, seed=21, truth=root / "truth_off")
    generate(root / "on", "--sujo", *NEW, n=400, seed=21, truth=root / "truth_on")
    truth = list(csv.DictReader((next((root / "truth_on").glob("*.csv"))).open(encoding="utf-8")))
    return root, truth


def _sha(folder: Path) -> dict[str, str]:
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.glob("*-procNFe*.xml")}


def _inf(path: Path):
    return ET.parse(path).getroot().find(".//n:infNFe", NS)


def _t(node, path):
    e = node.find(path, NS)
    return None if e is None else e.text


def _fiscal(truth):
    return [t for t in truth if t["item"] or t["anomalia"] in NOTE_LEVEL]


def test_new_options_never_change_the_notes_of_the_original_sorteio(runs):
    root, truth = runs
    off, on = _sha(root / "off"), _sha(root / "on")
    labelled = {t["arquivo"] for t in _fiscal(truth)}
    assert set(off) <= set(on)                                         # the extras only add files
    assert [n for n in off if off[n] != on[n] and n not in labelled] == []
    assert set(on) - set(off)                                          # imports and returns were written


def test_every_plantable_rule_is_planted_once_per_cycle(runs):
    _, truth = runs
    catalog = R.load_rule_set()["catalog"]
    planted = {r["anomaly"]["label"] for r in catalog["rules"] if r["anomaly"]["state"] == "planted"}
    got = Counter(t["anomalia"] for t in _fiscal(truth))
    assert planted == set(got), planted ^ set(got)
    assert len(planted) == 16                                          # 17 L0/L1 rules minus B02 (not plantable)
    for t in _fiscal(truth):
        assert (t["item"] == "") == (t["anomalia"] in NOTE_LEVEL), t
    assert len({t["arquivo"] for t in _fiscal(truth)}) == len(_fiscal(truth))   # one fiscal anomaly per note


def test_each_anomaly_changes_only_what_its_rule_reads(runs):
    root, truth = runs
    checked = set()
    for t in _fiscal(truth):
        if not t["item"]:
            continue
        inf = _inf(root / "on" / t["arquivo"])
        d = inf.find(f"n:det[@nItem='{t['item']}']", NS)
        ib, lab = "n:imposto/n:IBSCBS", t["anomalia"]
        cst, cclass = _t(d, f"{ib}/n:CST"), _t(d, f"{ib}/n:cClassTrib")
        vbc, vprod = D(_t(d, f"{ib}/n:gIBSCBS/n:vBC")), D(_t(d, "n:prod/n:vProd"))
        cbs = f"{ib}/n:gIBSCBS/n:gCBS"
        if lab == "cclasstrib_inexistente":
            assert cclass.endswith("099")
        elif lab == "cclasstrib_fora_vigencia":
            assert (cst, cclass) == ("220", "220001")
        elif lab == "cclasstrib_nao_nfe":
            assert (cst, cclass) == ("000", "000006")
        elif lab == "cfop_cst_incoerente":
            assert (_t(d, "n:prod/n:CFOP"), cclass) == ("3102", "000003")
        elif lab == "grupo_cst_incoerente":
            assert cst == "515" and d.find(f"{cbs}/n:gDif", NS) is None
        elif lab == "ncm_fora_lista":
            assert (cclass, _t(d, "n:prod/n:NCM")) == ("200038", "84249090")
        elif lab == "reducao_divergente":
            assert D(_t(d, f"{cbs}/n:gRed/n:pRedAliq")) == 50
            assert D(_t(d, f"{cbs}/n:gRed/n:pAliqEfet")) == D("0.45")       # effective rate follows the declared one
        elif lab == "aliquota_divergente":
            assert D(_t(d, f"{cbs}/n:pCBS")) == D("0.95")
            assert D(_t(d, f"{cbs}/n:vCBS")) == (vbc * D("0.95") / 100).quantize(D("0.01"))
        elif lab == "aliquota_efetiva_divergente":
            assert D(_t(d, f"{cbs}/n:gRed/n:pAliqEfet")) == D("0.37")
            assert D(_t(d, f"{cbs}/n:vCBS")) == (vbc * D("0.37") / 100).quantize(D("0.01"))
        elif lab == "vbc_composicao_divergente":
            vicms = D(_t(d, "n:imposto/n:ICMS//n:vICMS"))
            assert D(_t(d, "n:imposto/n:PIS//n:vPIS")) > 0 and vbc == vprod - vicms
        elif lab == "valor_tributo_divergente":
            p = D(_t(d, f"{cbs}/n:gRed/n:pAliqEfet") or _t(d, f"{cbs}/n:pCBS"))
            vdif = D(_t(d, f"{cbs}/n:gDif/n:vDif") or "0")
            assert D(_t(d, f"{cbs}/n:vCBS")) - ((vbc * p / 100).quantize(D("0.01")) - vdif) == D("0.37")
        elif lab == "vibs_soma_divergente":
            uf, mun = (D(_t(d, f"{ib}/n:gIBSCBS/n:{g}/n:v{g[1:]}")) for g in ("gIBSUF", "gIBSMun"))
            assert D(_t(d, f"{ib}/n:gIBSCBS/n:vIBS")) - (uf + mun) == D("0.05")
            assert D(_t(inf, "n:total/n:IBSCBSTot/n:gIBS/n:vIBS")) == sum(   # the note total follows the items
                D(_t(x, f"{ib}/n:gIBSCBS/n:vIBS")) for x in inf.findall("n:det", NS))
        elif lab == "devolucao_divergente":
            ref = _t(inf, "n:ide/n:NFref/n:refNFe")
            orig = _inf(root / "on" / f"{ref}-procNFe.xml")
            o = orig.find(f"n:det[@nItem='{t['item']}']", NS)
            assert _t(inf, "n:ide/n:finNFe") == "4" and _t(o, f"{ib}/n:cClassTrib") != cclass
            assert _t(o, "n:prod/n:NCM") == _t(d, "n:prod/n:NCM")
        elif lab == "cclasstrib_incoerente":
            assert t["item"] == "1"
        checked.add(lab)
    assert len(checked) == 14


def test_import_notes_carry_the_declaration_and_the_import_tax_in_the_base(runs):
    root, _ = runs
    imports = [p for p in (root / "on").glob("*-procNFe.xml") if "<CFOP>3102</CFOP>" in p.read_text(encoding="utf-8")]
    assert imports
    for p in imports:
        inf = _inf(p)
        assert (_t(inf, "n:ide/n:idDest"), _t(inf, "n:ide/n:tpNF"), _t(inf, "n:ide/n:serie")) == ("3", "0", "890")
        assert _t(inf, "n:emit/n:enderEmit/n:UF") == "GO" and _t(inf, "n:dest/n:enderDest/n:UF") == "EX"
        assert _t(inf, "n:dest/n:idEstrangeiro") and _t(inf, "n:dest/n:CNPJ") is None
        vii_items = D(0)
        for d in inf.findall("n:det", NS):
            assert _t(d, "n:prod/n:DI/n:nDI").startswith("26BR") and _t(d, "n:prod/n:DI/n:adi/n:nSeqAdic")
            vii = D(_t(d, "n:imposto/n:II/n:vII"))
            vii_items += vii
            vprod, vicms = D(_t(d, "n:prod/n:vProd")), D(_t(d, "n:imposto/n:ICMS//n:vICMS") or "0")
            pis = D(_t(d, "n:imposto/n:PIS//n:vPIS") or "0") + D(_t(d, "n:imposto/n:COFINS//n:vCOFINS") or "0")
            vbc = D(_t(d, "n:imposto/n:IBSCBS/n:gIBSCBS/n:vBC"))
            assert vbc == vprod + vii - vicms - pis                         # UB16-10 with vII
        tot = inf.find("n:total/n:ICMSTot", NS)
        assert D(_t(tot, "n:vII")) == vii_items
        assert D(_t(tot, "n:vNF")) == D(_t(tot, "n:vProd")) + D(_t(tot, "n:vIPI")) + vii_items


def test_returns_reference_a_clean_note_of_the_batch_and_mirror_its_items(runs):
    root, truth = runs
    files = {p.name for p in (root / "on").glob("*.xml")}
    labelled = {t["arquivo"] for t in truth}
    corrupt = {t["arquivo"] for t in truth if t["anomalia"] == "xml_corrompido"}
    returns = [p for p in (root / "on").glob("*-procNFe.xml")
               if p.name not in corrupt and _t(_inf(p), "n:ide/n:serie") == "891"]
    assert returns
    for p in returns:
        inf = _inf(p)
        ref = _t(inf, "n:ide/n:NFref/n:refNFe")
        assert f"{ref}-procNFe.xml" in files and f"{ref}-procNFe.xml" not in labelled   # original exists, clean
        orig = _inf(root / "on" / f"{ref}-procNFe.xml")
        assert _t(inf, "n:emit/n:CNPJ") == _t(orig, "n:emit/n:CNPJ")
        assert _t(inf, "n:ide/n:dhEmi") > _t(orig, "n:ide/n:dhEmi")
        assert [_t(d, "n:prod/n:NCM") for d in inf.findall("n:det", NS)] == \
            [_t(d, "n:prod/n:NCM") for d in orig.findall("n:det", NS)]


def test_control_counts_the_extra_notes(runs):
    root, _ = runs
    ctl = json.loads((root / "on" / "controle_lote.json").read_text(encoding="utf-8"))
    notes = [p for p in (root / "on").glob("*-procNFe.xml")]
    assert ctl["notas"] == len(notes) and ctl["versao_gerador"] == "lambda4-3"
