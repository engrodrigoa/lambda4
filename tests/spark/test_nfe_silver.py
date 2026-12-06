"""NF-e silver on local Spark + Delta (milestone 2): bronze -> nota/item/evento/arquivo + quarantine, reconcile, the
ground-truth gate, idempotent reruns and identity across delivery batches."""
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pipelines.commons.ctrl import DeltaCtrl
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.task import EXIT_OK, run_task
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE, NfeLanding, key_dv
from pipelines.nfe.gates.silver_truth import run_gate
from pipelines.nfe.nfe01_claim import run_claim
from pipelines.nfe.nfe02_bronze import run_bronze
from pipelines.nfe.nfe03_silver import run_silver
from pipelines.nfe.nfe04_reconcile import run_reconcile
from tests.test_nfe_ingest import generate

pytestmark = pytest.mark.spark
NOW = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)


@pytest.fixture
def env(lake, spark, tmp_path):
    for db in ("nfe_bronze", "nfe_silver", "nfe_ref", "nfe_eval", "ctrl", "audit"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    nl = NfeLanding(tmp_path / "landing" / "nfe")
    return nl, DeltaCtrl(spark).ensure(), Quarantine(spark).ensure()


def _run(fn):
    return run_task(fn, pipeline=PIPELINE, task_id="t", layer="silver")


def _load(spark, nl, ctrl, quarantine):
    assert _run(lambda t: run_claim(t, ctrl, nl, now=NOW)) == EXIT_OK
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_OK
    assert _run(lambda t: run_silver(t, spark, ctrl, quarantine)) == EXIT_OK      # quarantine is WARN only
    assert _run(lambda t: run_reconcile(t, spark, ctrl, nl, budget_gib=20)) == EXIT_OK


def _outcomes(spark, bid):
    return {r["file_name"]: (r["outcome"], r["reason"], r["resend_of_batch"])
            for r in spark.table(M.ARQUIVO_TABLE).where(f"_batch_id = '{bid}'").collect()}


def test_dv_expression_matches_the_python_rule(spark):
    keys = ["5226090731992900012755004000043457115626564", "5226095862924000013055001000003514197742651",
            "1726099213AB4CD5000155001000000001100000001", "0000000000000000000000000000000000000000000"]
    assert {len(k) for k in keys} == {43}
    df = spark.createDataFrame([(k,) for k in keys], "k string")
    got = [r["dv"] for r in df.select(M.dv_mod11(df.k, 43).alias("dv")).collect()]
    assert got == [key_dv(k) for k in keys]
    cnpjs = spark.createDataFrame([("12ABC34501DE35",), ("11222333000181",), ("11222333000180",)], "c string")
    assert [r["ok"] for r in cnpjs.select(M.cnpj_ok(cnpjs.c).alias("ok")).collect()] == [True, True, False]


def test_silver_end_to_end_matches_the_ground_truth(env, spark):
    nl, ctrl, quarantine = env
    generate(nl.inbox / "lote_001", "--sujo", "--corrupt-rate", "0.08", "--cancel-rate", "0.15", "--dup-rate", "0.1",
             "--data-anomaly-rate", "0.35", n=60, truth=nl.truth)
    _load(spark, nl, ctrl, quarantine)
    [b] = ctrl.batches(PIPELINE)
    bid = b["batch_id"]
    assert b["status"] == "RECONCILED"

    out = _outcomes(spark, bid)
    reasons = {o[1] for o in out.values() if o[0] == "quarantine"}
    # every kind of data anomaly is present in this seed, so each rule was exercised
    assert {"xml_corrompido", "chave_invalida", "chave_divergente_protocolo", "nao_autorizada",
            "cnpj_emitente_invalido", "chave_conflitante", "evento_sem_nota"} <= reasons
    assert {o[0] for o in out.values()} == {"nota", "evento", "quarantine", "resend"}

    nota = spark.table(M.NOTA_TABLE)
    assert nota.count() == sum(1 for o in out.values() if o[0] == "nota")
    assert nota.where("dh_emissao IS NULL OR v_nf IS NULL OR emit_cnpj IS NULL OR _issue_month <> 202609").count() == 0
    item = spark.table(M.ITEM_TABLE)
    assert item.count() == nota.agg({"qtd_itens": "sum"}).first()[0]
    assert item.where("cclasstrib IS NULL OR cst_ibscbs IS NULL OR vprod IS NULL OR v_cbs IS NULL").count() == 0
    assert item.where("cst_ibscbs = '200'").where("p_red_aliq_cbs IS NULL").count() == 0   # gRed typed
    status = {r["status"]: r["n"] for r in spark.sql(
        f"SELECT status, count(*) AS n FROM {M.NOTA_STATUS_VIEW} GROUP BY status").collect()}
    assert status["cancelada"] == spark.table(M.EVENTO_TABLE).where("tp_evento = '110111'").count() > 0

    q = spark.table("audit.quarantine").where(f"pipeline = 'nfe' AND batch_id = '{bid}'")
    assert q.count() == sum(1 for o in out.values() if o[0] == "quarantine")
    assert q.where("raw_record IS NULL").count() == 0

    gate = {}
    assert _run(lambda t: gate.update(run_gate(t, spark, nl))) == EXIT_OK
    assert gate["false_positives"] == 0 and gate["misses"] == 0 and gate["caught"] == gate["planted"] > 0


def test_rerun_of_a_batch_replaces_its_rows(env, spark):
    nl, ctrl, quarantine = env
    generate(nl.inbox / "lote_001", "--sujo", "--corrupt-rate", "0.1", "--data-anomaly-rate", "0.2", n=30)
    _load(spark, nl, ctrl, quarantine)
    [b] = ctrl.batches(PIPELINE)
    before = {t: spark.table(t).count() for t in (M.NOTA_TABLE, M.ITEM_TABLE, M.EVENTO_TABLE, M.ARQUIVO_TABLE,
                                                   "audit.quarantine")}
    ctrl.upsert_batch({**ctrl.get_batch(PIPELINE, b["batch_id"]), "status": "BRONZE"})
    assert _run(lambda t: run_silver(t, spark, ctrl, quarantine)) == EXIT_OK
    after = {t: spark.table(t).count() for t in before}
    assert after == before
    assert _outcomes(spark, b["batch_id"]) and all(o[2] in (None, b["batch_id"])
                                                   for o in _outcomes(spark, b["batch_id"]).values())


def test_identity_across_delivery_batches(env, spark):
    """Batch 2 resends batch 1 notes (same seed), cancels some of them, and brings one note of batch 1 with other
    content: resends point to batch 1, the events link to batch 1 notes, the other version is quarantined and the
    batch 1 note stays as it was."""
    nl, ctrl, quarantine = env
    generate(nl.inbox / "lote_001", n=20, seed=5)
    _load(spark, nl, ctrl, quarantine)
    [b1] = ctrl.batches(PIPELINE)
    first = {r["chave_acesso"]: r["_file_sha256"] for r in spark.table(M.NOTA_TABLE).collect()}

    generate(nl.inbox / "lote_002", "--cancel-rate", "0.5", n=10, seed=5)
    note = sorted(Path(nl.inbox / "lote_002").glob("*-procNFe.xml"))[0]
    altered = note.read_text(encoding="utf-8").replace("SEM VALOR FISCAL.", "SEM VALOR FISCAL. OUTRA VERSAO.")
    (note.parent / note.name.replace(".xml", "-v9.xml")).write_text(altered, encoding="utf-8")   # EXTRA: WARN
    _load(spark, nl, ctrl, quarantine)
    b2 = next(b for b in ctrl.batches(PIPELINE) if b["batch_id"] != b1["batch_id"])
    out = _outcomes(spark, b2["batch_id"])

    resends = [o for o in out.values() if o[0] == "resend"]
    assert len(resends) == 10 and all(o[2] == b1["batch_id"] for o in resends)
    assert out[note.name.replace(".xml", "-v9.xml")][:2] == ("quarantine", "chave_conflitante")
    events = [o for o in out.values() if o[0] == "evento"]
    assert events and spark.table(M.EVENTO_TABLE).where(f"_batch_id = '{b2['batch_id']}'").count() == len(events)
    assert spark.table(M.NOTA_TABLE).where(f"_batch_id = '{b2['batch_id']}'").count() == 0
    assert {r["chave_acesso"]: r["_file_sha256"] for r in spark.table(M.NOTA_TABLE).collect()} == first


def test_a_quarantined_note_is_never_in_silver(env, spark):
    nl, ctrl, quarantine = env
    generate(nl.inbox / "lote_001", "--data-anomaly-rate", "1.0", n=12, seed=3)
    shutil.rmtree(nl.truth, ignore_errors=True)
    _load(spark, nl, ctrl, quarantine)
    [b] = ctrl.batches(PIPELINE)
    out = _outcomes(spark, b["batch_id"])
    refused = {o for o, (kind, _, _) in out.items() if kind == "quarantine"}
    assert refused
    kept_files = {r["file_name"] for r in spark.table(M.NOTA_TABLE).select("file_name").collect()}
    kept_files |= {r["file_name"] for r in spark.table(M.EVENTO_TABLE).select("file_name").collect()}
    assert not refused & kept_files


def test_imports_returns_and_fiscal_anomalies_reach_silver_as_notes(env, spark):
    """Milestone 3b: fiscal anomalies are findings, never entry rules (all reach silver as notes); import notes
    bring vII, the DI and the foreign supplier; returns point at a note of the same batch."""
    nl, ctrl, quarantine = env
    generate(nl.inbox / "lote_001", "--fiscal-anomaly-rate", "0.3", "--import-rate", "0.3", "--return-rate", "0.3",
             n=60, truth=nl.truth)
    _load(spark, nl, ctrl, quarantine)
    [b] = ctrl.batches(PIPELINE)
    out = _outcomes(spark, b["batch_id"])
    assert {o[0] for o in out.values()} == {"nota"}                    # no fiscal anomaly is quarantined
    assert _run(lambda t: run_gate(t, spark, nl)) == EXIT_OK            # silver x truth with the new labels

    item = spark.table(M.ITEM_TABLE)
    imp = item.where("cfop = '3102'")
    assert imp.count() > 0 and imp.where("v_ii IS NULL OR n_di IS NULL OR id_dest <> '3'").count() == 0
    assert item.where("cfop <> '3102'").where("v_ii IS NOT NULL").count() == 0
    nota = spark.table(M.NOTA_TABLE)
    assert nota.where("id_dest = '3'").where("dest_id_estrangeiro IS NULL OR dest_cod_pais IS NULL "
                                             "OR v_ii IS NULL").count() == 0   # 0 % II is a valid rate
    ret = nota.where("serie = 891")
    assert ret.count() > 0
    originals = nota.selectExpr("chave_acesso AS chave_referenciada")
    assert ret.join(originals, "chave_referenciada", "left_anti").count() == 0       # every original is in silver
