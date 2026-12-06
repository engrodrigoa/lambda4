"""NF-e milestone 1 (ADR 0012): ported generator (control v2, events, truth), contract, claim + custody check."""
import csv
import hashlib
import json
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from pipelines.commons.ctrl import InMemoryCtrl
from pipelines.commons.task import EXIT_OK, EXIT_SKIPPED, run_task
from pipelines.nfe import contract
from pipelines.nfe.contract import CONTROL_FILE, PIPELINE, ControlFileError, NfeLanding, parse_control
from pipelines.nfe.nfe01_claim import run_claim
from pipelines.nfe.simulator import gen_nfe

GEN = Path(gen_nfe.__file__)
NS = {"n": "http://www.portalfiscal.inf.br/nfe"}
NOW = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)


def generate(inbox: Path, *extra: str, n: int = 30, seed: int = 11, truth: Path | None = None) -> None:
    cmd = [sys.executable, "-I", str(GEN), "--inbox", str(inbox), "--n", str(n), "--seed", str(seed),
           "--data-ini", "2026-09-01", "--data-fim", "2026-09-30", *extra]
    if truth:
        cmd += ["--truth-dir", str(truth)]
    subprocess.run(cmd, check=True, capture_output=True)


@pytest.fixture(scope="module")
def batch(tmp_path_factory) -> tuple[Path, Path]:
    """One dirty batch with cancellations, in a module-scoped folder (copied by the tests that change it)."""
    root = tmp_path_factory.mktemp("gen")
    generate(root / "lote_001", "--sujo", "--cancel-rate", "0.2", n=40, truth=root / "truth")
    return root / "lote_001", root / "truth"


# ------------------------------------------------------------------------------------------------- generator port
def test_control_v2_lists_every_file_with_its_hash(batch):
    inbox, _ = batch
    ctl = json.loads((inbox / CONTROL_FILE).read_text(encoding="utf-8"))
    files = sorted(p.name for p in inbox.glob("*.xml"))
    assert ctl["contrato"] == 2 and ctl["arquivos"] == len(files) == len(ctl["arquivos_lista"])
    assert [f["nome"] for f in ctl["arquivos_lista"]] == files
    for f in ctl["arquivos_lista"]:
        data = (inbox / f["nome"]).read_bytes()
        assert f["bytes"] == len(data) and f["sha256"] == hashlib.sha256(data).hexdigest()


def test_control_declares_vnf_sum_and_issue_window(batch):
    inbox, _ = batch
    ctl = json.loads((inbox / CONTROL_FILE).read_text(encoding="utf-8"))
    total, seen = Decimal("0"), set()
    for p in inbox.glob("*-procNFe*.xml"):
        try:
            root = ET.fromstring(p.read_bytes())
        except ET.ParseError:            # truncated in transport: its vNF is declared but unreadable here
            continue
        chave = root.find("n:protNFe/n:infProt/n:chNFe", NS).text
        if chave not in seen:            # resends carry the same note
            seen.add(chave)
            total += Decimal(root.find("n:NFe/n:infNFe/n:total/n:ICMSTot/n:vNF", NS).text)
    assert Decimal(ctl["soma_vnf"]) >= total > 0
    assert ctl["dh_emi_min"].startswith("2026-09") and ctl["dh_emi_max"].startswith("2026-09")


def test_cancellation_events_reference_their_note(batch):
    inbox, _ = batch
    events = sorted(inbox.glob("*_110111_01-procEventoNFe.xml"))
    assert events
    for ev in events:
        root = ET.fromstring(ev.read_bytes())
        chave = root.find("n:evento/n:infEvento/n:chNFe", NS).text
        note = ET.fromstring((inbox / f"{chave}-procNFe.xml").read_bytes())
        assert root.find("n:evento/n:infEvento/n:tpEvento", NS).text == "110111"
        assert root.find("n:evento/n:infEvento/n:detEvento/n:nProt", NS).text == \
            note.find("n:protNFe/n:infProt/n:nProt", NS).text
        assert root.find("n:retEvento/n:infEvento/n:cStat", NS).text == "135"


def test_truth_is_outside_the_delivery_and_named_by_batch_id(batch):
    inbox, truth = batch
    bid = contract.batch_id("lote_001", (inbox / CONTROL_FILE).read_bytes())
    assert [p.name for p in truth.iterdir()] == [f"{bid}.csv"]
    assert not list(inbox.glob("*.csv"))
    with (truth / f"{bid}.csv").open(encoding="utf-8") as f:
        kinds = {r["anomalia"] for r in csv.DictReader(f)}
    assert "cancelada" in kinds


def test_events_do_not_change_the_notes(tmp_path):
    generate(tmp_path / "a" / "lote", "--sujo", "--cancel-rate", "0")
    generate(tmp_path / "b" / "lote", "--sujo", "--cancel-rate", "0.3")
    notes = {p.name: p.read_bytes() for p in (tmp_path / "a" / "lote").glob("*.xml")}
    with_events = {p.name: p.read_bytes() for p in (tmp_path / "b" / "lote").glob("*.xml")
                   if "procEvento" not in p.name}
    assert notes == with_events


def test_batch_id_rule_is_the_same_in_simulator_and_pipeline():
    raw = b'{"lote": "lote_001", "arquivos": 0}'
    assert gen_nfe.batch_id("lote_001", raw) == contract.batch_id("lote_001", raw)
    assert contract.valid_batch_id(contract.batch_id("lote_001", raw))
    assert not contract.valid_batch_id("lote_001__abc' OR 1=1 --")


def test_access_keys_verify_including_alphanumeric_cnpj(tmp_path):
    generate(tmp_path / "lote", "--pct-cnpj-alfa", "0.5", n=60)
    keys = [p.name[:44] for p in (tmp_path / "lote").glob("*-procNFe.xml")]
    assert any(not k.isdigit() for k in keys)
    assert all(contract.key_valid(k) for k in keys)
    bad = keys[0][:43] + str((int(keys[0][43]) + 1) % 10)
    assert not contract.key_valid(bad)


# ------------------------------------------------------------------------------------------------- control file
def test_parse_control_contract_1_and_errors():
    cf = parse_control(b'{"lote": "lote_001", "arquivos": 3, "notas": 3}')
    assert cf.contract == 1 and not cf.lists_files and cf.files_declared == 3
    for raw in (b"not json", b"[]", b'{"lote": "../x", "arquivos": 1}', b'{"lote": "a", "arquivos": -1}',
                b'{"lote": "a", "arquivos": 1, "contrato": 2}',
                b'{"lote": "a", "arquivos": 2, "contrato": 2, "arquivos_lista": [{"nome": "x.xml", "bytes": 1, '
                b'"sha256": "' + b"0" * 64 + b'"}]}'):
        with pytest.raises(ControlFileError):
            parse_control(raw)


# ------------------------------------------------------------------------------------------------- claim
def _landing(tmp_path: Path, batch_dir: Path | None = None, name: str = "lote_001") -> NfeLanding:
    nl = NfeLanding(tmp_path / "landing" / "nfe")
    nl.inbox.mkdir(parents=True)
    if batch_dir is not None:
        shutil.copytree(batch_dir, nl.inbox / name)
    return nl


def _claim(ctrl, nl, **kw) -> tuple[int, dict]:
    out = {}

    def body(task):
        out.update(run_claim(task, ctrl, nl, now=NOW, **kw))

    return run_task(body, pipeline=PIPELINE, task_id="nfe01_claim", layer="landing"), out


def test_claim_moves_a_complete_batch_and_checks_every_file(tmp_path, batch):
    nl = _landing(tmp_path, batch[0])
    (nl.inbox / "lote_002").mkdir()                       # delivery in progress: no control file yet
    ctrl = InMemoryCtrl()
    code, out = _claim(ctrl, nl)
    assert code == EXIT_OK
    [bid] = out["claimed"]
    row = ctrl.get_batch(PIPELINE, bid)
    assert row["status"] == "IN_CUSTODY" and row["claim_month"] == 202612
    assert row["files_found"] == row["files_declared"] and row["last_error"] is None
    assert Path(row["custody_path"]) == nl.custody(202612, bid) and Path(row["custody_path"]).is_dir()
    assert not (nl.inbox / "lote_001").exists() and (nl.inbox / "lote_002").is_dir()
    files = ctrl.delivery_files(PIPELINE, bid)
    assert len(files) == row["files_found"] and {f["status"] for f in files} == {"OK"}


def test_claim_flags_a_tampered_and_a_missing_file(tmp_path, batch):
    nl = _landing(tmp_path, batch[0])
    xmls = sorted((nl.inbox / "lote_001").glob("*-procNFe.xml"))
    xmls[0].write_bytes(xmls[0].read_bytes() + b" ")
    xmls[1].unlink()
    ctrl = InMemoryCtrl()
    code, out = _claim(ctrl, nl)
    assert code == EXIT_OK                                 # WARN: the batch still goes on with what arrived
    row = ctrl.get_batch(PIPELINE, out["incomplete"][0])
    assert row["status"] == "INCOMPLETE" and "HASH_MISMATCH=1" in row["last_error"] and "MISSING=1" in row["last_error"]
    by_name = {f["file_name"]: f["status"] for f in ctrl.delivery_files(PIPELINE, row["batch_id"])}
    assert by_name[xmls[0].name] == "HASH_MISMATCH" and by_name[xmls[1].name] == "MISSING"


def test_claim_rejects_an_unreadable_control_file(tmp_path, batch):
    nl = _landing(tmp_path, batch[0])
    (nl.inbox / "lote_001" / CONTROL_FILE).write_text("{truncated", encoding="utf-8")
    ctrl = InMemoryCtrl()
    code, out = _claim(ctrl, nl)
    assert code == EXIT_OK                                 # the BLOCK is raised by nfe04, after the others load
    [name] = out["rejected"]
    row = ctrl.get_batch(PIPELINE, name)
    assert row["status"] == "REJECTED" and "not JSON" in row["last_error"]
    assert Path(row["custody_path"]).is_dir() and "rejected" in row["custody_path"]


def test_the_same_delivery_again_is_set_aside(tmp_path, batch):
    nl = _landing(tmp_path, batch[0])
    ctrl = InMemoryCtrl()
    _claim(ctrl, nl)
    shutil.copytree(batch[0], nl.inbox / "lote_001")
    code, out = _claim(ctrl, nl)
    assert code == EXIT_SKIPPED      # nothing new for bronze; the WARN is recorded all the same
    [bid] = [r["batch_id"] for r in ctrl.batches(PIPELINE)]
    assert [p.name.split(".redelivered-")[0] for p in (nl.root / "rejected" / "202612").iterdir()] == [bid]
    assert not (nl.inbox / "lote_001").exists()


def test_a_batch_claimed_by_a_run_that_died_is_checked_next_time(tmp_path, batch):
    nl = _landing(tmp_path)
    bid = contract.batch_id("lote_001", (batch[0] / CONTROL_FILE).read_bytes())
    shutil.copytree(batch[0], nl.custody(202612, bid))     # renamed, but ctrl was never written
    ctrl = InMemoryCtrl()
    code, out = _claim(ctrl, nl)
    assert code == EXIT_OK and out["checked"] == [bid]
    assert ctrl.get_batch(PIPELINE, bid)["status"] == "IN_CUSTODY"


def test_nothing_to_claim_is_a_skip(tmp_path, batch):
    nl = _landing(tmp_path)
    code, _ = _claim(InMemoryCtrl(), nl)
    assert code == EXIT_SKIPPED


def test_a_stalled_delivery_is_a_warning(tmp_path, batch):
    nl = _landing(tmp_path, batch[0])
    (nl.inbox / "lote_002").mkdir()
    code, out = _claim(InMemoryCtrl(), nl, stall_hours=-1)
    assert code == EXIT_OK and out["in_progress"] == ["lote_002"]      # WARN, the complete batch is claimed


def test_custody_paths_never_take_unsafe_names(tmp_path):
    nl = _landing(tmp_path)
    bad = nl.inbox / "lote 001;rm"
    bad.mkdir()
    (bad / CONTROL_FILE).write_text(json.dumps({"lote": "lote 001;rm", "arquivos": 0}), encoding="utf-8")
    ctrl = InMemoryCtrl()
    _, out = _claim(ctrl, nl)
    assert out["rejected"] and re.fullmatch(r"invalid__[0-9a-f]{12}", out["rejected"][0])


def test_pipeline_code_never_reads_the_ground_truth():
    """P5 / ADR 0012 §2: only gate modules (pipelines/nfe/gates/) may read nfe_eval or the truth folder."""
    pkg = Path(contract.__file__).parent
    allowed = {pkg / "contract.py"}                        # defines the path, reads nothing
    offenders = [p.name for p in pkg.rglob("*.py")
                 if p not in allowed and "simulator" not in p.parts and "gates" not in p.parts
                 and re.search(r"nfe_eval|\.truth\b|truth/", p.read_text(encoding="utf-8"))]
    assert offenders == []
