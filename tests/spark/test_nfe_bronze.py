"""NF-e bronze + reconcile on local Spark + Delta (ADR 0012): custody -> nfe_bronze.xml_raw, ctrl.delivery_*.
Reconcile closes batches in SILVER (milestone 2), so the end-to-end cases run nfe03 between bronze and reconcile."""
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pipelines.commons import dq
from pipelines.commons.ctrl import DeltaCtrl
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.task import EXIT_FAILED, EXIT_OK, EXIT_SKIPPED, run_task
from pipelines.nfe.contract import BRONZE_TABLE, PIPELINE, NfeLanding, sha256_file
from pipelines.nfe.nfe01_claim import run_claim
from pipelines.nfe.nfe02_bronze import run_bronze
from pipelines.nfe.nfe03_silver import run_silver
from pipelines.nfe.nfe04_reconcile import run_reconcile
from tests.test_nfe_ingest import generate

pytestmark = pytest.mark.spark
NOW = datetime(2026, 12, 5, 15, 0, tzinfo=UTC)


@pytest.fixture
def env(lake, spark, tmp_path):
    for db in ("nfe_bronze", "nfe_silver", "ctrl", "audit"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    nl = NfeLanding(tmp_path / "landing" / "nfe")
    generate(nl.inbox / "lote_001", "--sujo", "--corrupt-rate", "0.1", "--cancel-rate", "0.2", n=25)
    ctrl = DeltaCtrl(spark).ensure()
    return nl, ctrl


def _run(fn, task_id="t"):
    return run_task(fn, pipeline=PIPELINE, task_id=task_id, layer="bronze")


def test_claim_bronze_reconcile_end_to_end(env, spark):
    nl, ctrl = env
    assert _run(lambda t: run_claim(t, ctrl, nl, now=NOW)) == EXIT_OK
    [b] = ctrl.batches(PIPELINE)
    assert b["status"] == "IN_CUSTODY" and len(ctrl.delivery_files(PIPELINE, b["batch_id"])) == b["files_found"]

    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_OK
    df = spark.table(BRONZE_TABLE)
    rows = {r["file_name"]: r for r in df.collect()}
    assert len(rows) == b["files_found"]
    assert {r["doc_type"] for r in rows.values()} == {"nfe", "evento"}     # truncated files keep their root
    assert all(r["_claim_month"] == 202612 and r["_batch_id"] == b["batch_id"] for r in rows.values())
    custody = {f["file_name"]: f["sha256"] for f in ctrl.delivery_files(PIPELINE, b["batch_id"])}
    assert {k: r["_file_sha256"] for k, r in rows.items()} == custody
    assert ctrl.get_batch(PIPELINE, b["batch_id"])["status"] == "BRONZE"

    # a rerun of the same batch replaces it (replaceWhere), never duplicates
    ctrl.upsert_batch({**ctrl.get_batch(PIPELINE, b["batch_id"]), "status": "IN_CUSTODY"})
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_OK
    assert spark.table(BRONZE_TABLE).count() == len(rows)

    assert _run(lambda t: run_silver(t, spark, ctrl, Quarantine(spark).ensure())) == EXIT_OK
    assert _run(lambda t: run_reconcile(t, spark, ctrl, nl, budget_gib=20)) == EXIT_OK
    assert ctrl.get_batch(PIPELINE, b["batch_id"])["status"] == "RECONCILED"
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_SKIPPED


def test_non_utf8_file_is_kept_with_null_xml(env, spark):
    nl, ctrl = env
    _run(lambda t: run_claim(t, ctrl, nl, now=NOW))
    [b] = ctrl.batches(PIPELINE)
    bad = "52261200000000000000550010000000011000000010-procNFe.xml"
    # custody is immutable in production; here a file is planted before bronze to exercise the decode path
    custody = b["custody_path"]
    with open(f"{custody}/{bad}", "wb") as f:
        f.write(b'<?xml version="1.0"?><nfeProc>\xff\xfe</nfeProc>')
    size, sha = sha256_file(Path(custody) / bad)
    ctrl.append_delivery_files([{"pipeline": PIPELINE, "batch_id": b["batch_id"], "file_name": bad, "bytes": size,
                                 "sha256": sha, "declared_bytes": None, "declared_sha256": None, "status": "EXTRA",
                                 "run_id": "test", "checked_at": NOW}])
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_OK            # WARN only
    r = spark.table(BRONZE_TABLE).where(f"file_name = '{bad}'").first()
    assert r["decode_error"] is True and r["xml"] is None and r["doc_type"] == "unknown"


def test_a_file_changed_after_custody_blocks_bronze(env, spark):
    nl, ctrl = env
    _run(lambda t: run_claim(t, ctrl, nl, now=NOW))
    [b] = ctrl.batches(PIPELINE)
    victim = sorted(Path(b["custody_path"]).glob("*-procNFe.xml"))[0]
    victim.write_bytes(victim.read_bytes() + b"\n<!-- altered -->")
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_FAILED
    assert dq.severity_of("nfe.bronze_hash_match") is dq.Severity.BLOCK
    assert ctrl.get_batch(PIPELINE, b["batch_id"])["status"] == "IN_CUSTODY"   # not advanced


def test_a_rejected_batch_fails_reconcile_after_the_others_load(env, spark):
    nl, ctrl = env
    shutil.copytree(nl.inbox / "lote_001", nl.inbox / "lote_bad")
    (nl.inbox / "lote_bad" / "controle_lote.json").write_text("{", encoding="utf-8")
    assert _run(lambda t: run_claim(t, ctrl, nl, now=NOW)) == EXIT_OK
    assert _run(lambda t: run_bronze(t, spark, ctrl)) == EXIT_OK
    assert _run(lambda t: run_silver(t, spark, ctrl, Quarantine(spark).ensure())) == EXIT_OK
    # same run id (LAMBDA_RUN_ID) as the claim: the rejection of this run is raised here
    assert _run(lambda t: run_reconcile(t, spark, ctrl, nl, budget_gib=20)) == EXIT_FAILED
    statuses = sorted(r["status"] for r in ctrl.batches(PIPELINE))
    assert statuses == ["RECONCILED", "REJECTED"]
