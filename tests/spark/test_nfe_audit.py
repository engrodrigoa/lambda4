"""NF-e audit engine on local Spark + Delta (milestone 3c): a generated batch with every plantable fiscal anomaly goes
through ingest, the reference sync (the real RTC snapshot of the local Postgres, read-only) and the engine; the gate
finds every planted anomaly and nothing else and promotes the rule set; reruns write nothing; a simulated new RTC
version re-audits only the affected items and supersedes, never rewrites; B02 is tested on a synthetic annex
closure (not plantable on RTC 1.7.3)."""
import copy
from datetime import UTC, datetime

import pytest

from pipelines.commons.ctrl import DeltaCtrl
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.task import EXIT_OK, EXIT_SKIPPED, run_task
from pipelines.nfe import audit_model as A
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE, NfeLanding
from pipelines.nfe.gates.findings_truth import GATE_TABLE, run_gate
from pipelines.nfe.nfe01_claim import run_claim
from pipelines.nfe.nfe02_bronze import run_bronze
from pipelines.nfe.nfe03_silver import run_silver
from pipelines.nfe.nfe04_reconcile import run_reconcile
from pipelines.nfe.nfe05_ref_sync import read_rtc, run_sync
from pipelines.nfe.nfe06_audit import run_audit
from tests.test_nfe_ingest import generate

pytestmark = pytest.mark.spark
NOW = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
DBS = ("nfe_bronze", "nfe_silver", "nfe_ref", "nfe_findings", "nfe_eval", "ctrl", "audit")
GEN = ("--sujo", "--fiscal-anomaly-rate", "0.35", "--import-rate", "0.1", "--return-rate", "0.1")


@pytest.fixture(scope="module")
def rtc_snapshot():
    """The real RTC as nfe05 reads it (one repeatable-read transaction); skipped without the local Postgres."""
    try:
        from pipelines.commons.pg import connect

        with connect() as conn:
            version, tables = read_rtc(conn)
    except Exception as exc:                                       # noqa: BLE001 - any connection problem
        pytest.skip(f"local Postgres ref_rtc not available: {exc}")
    if not tables["tributo_situacao_tributaria"][1]:
        pytest.skip("ref_rtc has no tributo_situacao_tributaria rows")
    return version, tables


@pytest.fixture
def env(lake, spark, tmp_path):
    for db in DBS:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    nl = NfeLanding(tmp_path / "landing" / "nfe")
    yield nl, DeltaCtrl(spark).ensure(), Quarantine(spark).ensure()
    for db in DBS:                      # a database left in the session catalog points other tests at deleted files
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def _run(fn, layer="gold"):
    return run_task(fn, pipeline=PIPELINE, task_id="t", layer=layer)


def _load(spark, nl, ctrl, quarantine, rtc_snapshot, n=220, seed=31):
    generate(nl.inbox / "lote_001", *GEN, n=n, seed=seed, truth=nl.truth)
    assert _run(lambda t: run_claim(t, ctrl, nl, now=NOW), "landing") == EXIT_OK
    assert _run(lambda t: run_bronze(t, spark, ctrl), "bronze") == EXIT_OK
    assert _run(lambda t: run_silver(t, spark, ctrl, quarantine), "silver") == EXIT_OK
    assert _run(lambda t: run_reconcile(t, spark, ctrl, nl, budget_gib=20), "silver") == EXIT_OK
    assert _run(lambda t: run_sync(t, spark, source=rtc_snapshot, now=NOW), "silver") == EXIT_OK


def _audit(spark, ctrl, out=None, **kw):
    def body(t):
        res = run_audit(t, spark, ctrl, now=NOW, **kw)
        if out is not None:
            out.update(res)
    return _run(body)


def _next_version(snapshot, seq_add, mutate):
    version, tables = copy.deepcopy(snapshot)
    version = {**version, "carga_id": version["carga_id"] + seq_add, "sha": f"{seq_add:x}" * 40}
    mutate(tables)
    version["row_counts"] = {k.upper(): len(rows) for k, (_, rows) in tables.items()}
    return version, tables


def test_audit_finds_every_planted_anomaly_and_nothing_else(env, spark, rtc_snapshot):
    nl, ctrl, quarantine = env
    _load(spark, nl, ctrl, quarantine, rtc_snapshot)
    # half the items as a batch loaded before milestone 3b left them: no copy of the note's model / destination
    spark.sql(f"UPDATE {M.ITEM_TABLE} SET modelo = NULL, id_dest = NULL WHERE n_item % 2 = 1")
    res = {}
    assert _audit(spark, ctrl, res) == EXIT_OK
    assert res["scope"]["kinds"] == ["batch"] and res["new"] == res["in_run"] > 0
    cov = {(c["rule_id"]): c for c in res["coverage"]}
    assert all(c["in_scope"] == c["evaluated"] + c["not_judged"] for c in res["coverage"])
    assert cov["F02"]["evaluated"] > cov["F02"]["failed"] > 0              # clean returns are judged and pass
    assert cov["B02"]["failed"] == 0                                       # not plantable on the real RTC
    assert cov["A04"]["not_judged"] == cov["A04"]["not_judged_reasons"].get("classification_failed", 0)

    gate = {}
    assert _run(lambda t: gate.update(run_gate(t, spark, nl, now=NOW)), "quality") == EXIT_OK
    assert gate["passed"] and gate["promoted"] and not gate["unexercised"]
    assert gate["found"] == gate["planted"] >= 16
    assert spark.table(R.RULE_SET_TABLE).where("promoted").count() == 1
    assert spark.table(GATE_TABLE).where("rule_id = '*' AND passed").count() == 1

    f = spark.table(A.FINDING_TABLE)
    gaps = {r["rule_id"]: r["g"] for r in f.groupBy("rule_id").agg({"authorizer_gap": "max"})
            .withColumnRenamed("max(authorizer_gap)", "g").collect()}
    assert gaps["A01"] is True and gaps["D01"] is False and gaps["B01"] is False   # 2026 data, model 55
    one = f.where("rule_id = 'C02'").first()
    assert one["declared"]["pCBS"] == "0.9500" and one["expected"]["pCBS"] == "0.9000"
    assert one["delta_cbs"] < 0 and one["delta_informational"] and one["rtc_seq"] == rtc_snapshot[0]["carga_id"]

    # idempotent: nothing pending -> 99; a full re-audit with the same versions produces the same ids
    assert _audit(spark, ctrl) == EXIT_SKIPPED
    before = f.count()
    res = {}
    assert _audit(spark, ctrl, res, full=True) == EXIT_OK
    assert (res["new"], res["replaced"], res["cleared"]) == (0, 0, 0)
    assert spark.table(A.FINDING_TABLE).count() == before


def test_a_new_rtc_version_reaudits_only_the_affected_items_and_supersedes(env, spark, rtc_snapshot):
    nl, ctrl, quarantine = env
    _load(spark, nl, ctrl, quarantine, rtc_snapshot, n=160, seed=37)
    assert _audit(spark, ctrl) == EXIT_OK
    f0 = {r["finding_id"]: r for r in spark.table(A.FINDING_TABLE).collect()}

    # v2: the reduction of 200038 drops from 60 % to 50 % in the three taxes (a table change only this code feels)
    _, rows = rtc_snapshot[1]["classificacao_tributaria"]
    cltr = next(r["cltr_id"] for r in rows if r["cltr_cd"] == "200038")

    def cut(tables):
        for r in tables["percentual_reducao"][1]:
            if r["pere_cltr_id"] == cltr:
                r["pere_valor"] = 50.0
    assert _run(lambda t: run_sync(t, spark, source=_next_version(rtc_snapshot, 1, cut), now=NOW), "silver") == EXIT_OK
    res = {}
    assert _audit(spark, ctrl, res) == EXIT_OK
    assert res["scope"]["kinds"] == ["rtc_version"]
    items = spark.table(M.ITEM_TABLE)
    assert res["items"] == items.where("cclasstrib = '200038'").count()     # only the code that changed

    f1 = spark.table(A.FINDING_TABLE)
    assert f1.count() == len(f0) + res["new"]                              # append-only: nothing deleted
    untouched = [r for r in f0.values() if r["cclasstrib"] != "200038" and r["n_item"] is not None]
    now = {r["finding_id"]: r for r in f1.collect()}
    assert untouched and all(now[r["finding_id"]]["superseded_at"] is None for r in untouched)
    c01 = f1.where("rule_id = 'C01' AND superseded_at IS NULL AND rtc_seq = {}".format(
        rtc_snapshot[0]["carga_id"] + 1))
    assert c01.count() > 0 and c01.where("cclasstrib <> '200038'").count() == 0
    hist = spark.table(A.HISTORY_VIEW)
    replaced = hist.where("state = 'replaced'")
    assert replaced.count() == res["replaced"] > 0
    assert replaced.where("supersede_reason <> 'rtc_version'").count() == 0
    # same verdict and content under a new table version (the C01 ones that changed now pass: cleared below)
    assert replaced.where("content_changed").count() == 0 and replaced.where("content_changed IS NULL").count() == 0
    # the planted 50 % reduction now matches the table: its old C01 finding is cleared, not deleted
    cleared = hist.where("state = 'cleared' AND rule_id = 'C01'")
    assert cleared.count() >= 1 and res["cleared"] >= 1

    # v3: every annex item closes on 2026-08-31 (synthetic: RTC 1.7.3 has none), so B02 judges the September items
    def close(tables):
        for r in tables["anexo"][1]:
            r["anxo_fim_vigencia"] = "2026-08-31"
    v3 = _next_version(rtc_snapshot, 2, lambda t: (cut(t), close(t)))      # on top of v2: only the annexes change
    assert _run(lambda t: run_sync(t, spark, source=v3, now=NOW), "silver") == EXIT_OK
    res = {}
    assert _audit(spark, ctrl, res) == EXIT_OK
    b02 = spark.table(A.CURRENT_VIEW).where("rule_id = 'B02'")
    assert b02.count() > 0 and b02.where("cclasstrib NOT IN ('200038', '515001')").count() == 0
    assert b02.where("dt_emissao <= DATE'2026-08-31'").count() == 0
    assert b02.first()["evidence"] and b02.where("delta_total IS NULL").count() == 0
    assert res["scope"]["kinds"] == ["rtc_version"] and res["cleared"] == 0     # B02 adds; nothing passes now
