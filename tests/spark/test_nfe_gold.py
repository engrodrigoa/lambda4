"""NF-e gold on local Spark + Delta (milestone 4): a generated batch goes through ingest, reference sync (real RTC
snapshot, read-only), audit and gate; the gold reconciles with silver, every Δ is recomputed independently and
matches, the lead finding of the Spark window is the pure twin's, reruns exit 99, a re-audit rebuilds only its months,
and the gold refuses a tampered Δ and an unpromoted rule set."""
from collections import defaultdict
from datetime import timedelta
from decimal import Decimal

import pytest

from pipelines.commons.ctrl import DeltaCtrl
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.task import EXIT_FAILED, EXIT_OK, EXIT_SKIPPED
from pipelines.nfe import audit_model as A
from pipelines.nfe import gold_model as G
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import NfeLanding
from pipelines.nfe.gates.findings_truth import run_gate
from pipelines.nfe.nfe07_gold import run_gold
from tests.spark.test_nfe_audit import NOW, _audit, _load, _run

pytestmark = pytest.mark.spark
DBS = ("nfe_bronze", "nfe_silver", "nfe_ref", "nfe_findings", "nfe_gold", "nfe_eval", "ctrl", "audit")


@pytest.fixture
def env(lake, spark, tmp_path):
    for db in DBS:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    nl = NfeLanding(tmp_path / "landing" / "nfe")
    yield nl, DeltaCtrl(spark).ensure(), Quarantine(spark).ensure()
    for db in DBS:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


class Serve:
    """Captures what would go to Postgres (the serving copy itself is tested in tests/test_nfe_gold.py)."""

    def __init__(self):
        self.calls = []

    def __call__(self, frames, build_row, months, full):
        self.calls.append((frames, build_row, months, full))
        return {G.SERVING_TABLES[t]: df.height for t, df in frames.items()}


def _gold(spark, ctrl, out=None, now=NOW, **kw):
    def body(t):
        res = run_gold(t, spark, ctrl, now=now, **kw)
        if out is not None:
            out.update(res)
    return _run(body)


def _ready(spark, nl, ctrl, quarantine, rtc_snapshot, **kw):
    _load(spark, nl, ctrl, quarantine, rtc_snapshot, **kw)
    assert _audit(spark, ctrl) == EXIT_OK
    assert _run(lambda t: run_gate(t, spark, nl, now=NOW), "quality") == EXIT_OK


def test_gold_reconciles_with_silver_and_recomputes_every_delta(env, spark, rtc_snapshot):
    nl, ctrl, quarantine = env
    _ready(spark, nl, ctrl, quarantine, rtc_snapshot)
    serve, res = Serve(), {}
    assert _gold(spark, ctrl, res, serve=serve) == EXIT_OK

    current = spark.table(A.CURRENT_VIEW)
    with_delta = current.where("delta_total IS NOT NULL").count()
    assert res["recomputed"] == with_delta > 0
    ia = spark.table(G.ITEM_AUDIT_TABLE)
    assert ia.count() == spark.table(M.ITEM_TABLE).count() == res["items"]
    assert spark.table(G.NOTE_AUDIT_TABLE).count() == spark.table(M.NOTA_TABLE).count()
    assert res["findings"] == current.count()

    # the lead of the Spark window is the pure twin's
    by_item = defaultdict(list)
    for r in current.where("n_item IS NOT NULL").collect():
        by_item[(r["chave_acesso"], r["n_item"])].append(r.asDict())
    leads = {(r["chave_acesso"], r["n_item"]): r["lead_finding_id"] for r in ia.where("findings > 0").collect()}
    assert leads.keys() == by_item.keys()
    for key, fs in by_item.items():
        twin = G.lead_finding(fs)
        assert leads[key] == (twin["finding_id"] if twin else None), key

    # marts add up; cancelled notes leave the risk marts
    live = ia.where("NOT cancelled").agg({"at_stake": "sum"}).first()[0]
    issuer = spark.table(G.RISK_ISSUER_TABLE)
    assert issuer.agg({"at_stake": "sum"}).first()[0] == live
    assert spark.table(G.RISK_CODE_TABLE).agg({"items": "sum"}).first()[0] == ia.where("NOT cancelled").count()
    assert ia.where("cancelled AND at_stake > 0").count() == 0
    assert issuer.where("rank_at_stake = 1").count() == issuer.select("_issue_month").distinct().count()

    # the seal prerequisites hold for the batch; the serving copy got the marts and the build
    (idx,) = res["index"]
    assert idx["conferido"] and idx["rule_set_promoted"] and idx["findings"] == res["findings"]
    (frames, build_row, months, full), = serve.calls
    assert full and months == res["months"] and build_row["recompute_mismatches"] == 0
    assert frames[G.ITEM_AUDIT_TABLE].height == ia.where("findings > 0").count()
    assert spark.table(G.GOLD_BUILD_TABLE).count() == 1

    # nothing pending -> 99; --full rebuilds the same numbers
    assert _gold(spark, ctrl, serve=serve) == EXIT_SKIPPED
    res2 = {}
    assert _gold(spark, ctrl, res2, serve=serve, full=True) == EXIT_OK
    assert (res2["items"], res2["findings"], res2["at_stake"]) == (res["items"], res["findings"], res["at_stake"])


def test_gold_refuses_a_tampered_delta_and_an_unpromoted_rule_set(env, spark, rtc_snapshot):
    nl, ctrl, quarantine = env
    _ready(spark, nl, ctrl, quarantine, rtc_snapshot, n=120, seed=41)
    assert _gold(spark, ctrl) == EXIT_OK
    builds = spark.table(G.GOLD_BUILD_TABLE).count()

    one = spark.table(A.CURRENT_VIEW).where("rule_id = 'C01' AND delta_cbs IS NOT NULL").first()
    spark.sql(f"UPDATE {A.FINDING_TABLE} SET delta_cbs = delta_cbs + 0.01 WHERE finding_id = '{one['finding_id']}'")
    assert _gold(spark, ctrl, full=True) == EXIT_FAILED                    # nfe.gold_delta_recompute
    spark.sql(f"UPDATE {A.FINDING_TABLE} SET delta_cbs = delta_cbs - 0.01 WHERE finding_id = '{one['finding_id']}'")

    spark.sql(f"UPDATE {R.RULE_SET_TABLE} SET promoted = false")
    assert _gold(spark, ctrl, full=True) == EXIT_FAILED                    # nfe.gold_rule_set_unpromoted
    assert spark.table(G.GOLD_BUILD_TABLE).count() == builds               # nothing written by a refused build


def test_a_reaudit_rebuilds_only_its_months(env, spark, rtc_snapshot):
    nl, ctrl, quarantine = env
    _ready(spark, nl, ctrl, quarantine, rtc_snapshot, n=120, seed=43,
           extra=("--data-ini", "2026-08-01", "--data-fim", "2026-09-30"))      # two issue months
    assert _gold(spark, ctrl) == EXIT_OK
    first_months = spark.table(G.GOLD_BUILD_TABLE).first()["months"]
    assert len(first_months) >= 2

    # a pending audit run whose scope touched one month (what nfe06 writes when an RTC re-audit hits one month)
    row = spark.table(A.AUDIT_BATCH_TABLE).first().asDict()
    row.update(audit_run_id="reaudit-1", issue_months=[first_months[0]], batch_ids=[], scope_kinds=["rtc_version"],
               finished_at=row["finished_at"].replace(year=row["finished_at"].year + 1))
    spark.createDataFrame([row], A.ddl(A.AUDIT_BATCH_COLUMNS)).write.format("delta").mode("append") \
        .saveAsTable(A.AUDIT_BATCH_TABLE)
    before = {r["_issue_month"]: r["built_at"] for r in
              spark.table(G.RISK_ISSUER_TABLE).select("_issue_month", "built_at").distinct().collect()}
    res = {}
    assert _gold(spark, ctrl, res, now=NOW + timedelta(hours=1)) == EXIT_OK
    assert res["months"] == [first_months[0]] and res["pending"] == ["reaudit-1"]
    after = {r["_issue_month"]: r["built_at"] for r in
             spark.table(G.RISK_ISSUER_TABLE).select("_issue_month", "built_at").distinct().collect()}
    assert after.keys() == before.keys()
    assert after[first_months[0]] > before[first_months[0]]                    # the re-audited month is rebuilt
    assert all(after[m] == before[m] for m in after if m != first_months[0])   # the others are untouched
    assert sum(r["items"] for r in spark.table(G.RISK_ISSUER_TABLE).collect()) \
        == spark.table(G.ITEM_AUDIT_TABLE).where("NOT cancelled").count()
    assert isinstance(res["at_stake"], Decimal)
