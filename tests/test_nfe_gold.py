"""NF-e gold (milestone 4): the pure helpers of the marts (lead finding, grades, tax at stake, seal, scope), the
independent recomputation of the Δ checked against hand-computed values, and the Postgres serving copy written inside
a rolled-back transaction."""
from datetime import UTC, date, datetime
from decimal import Decimal as D

import pytest

from pipelines.nfe import gold_model as G
from pipelines.nfe import gold_recompute as GR
from pipelines.nfe.nfe07_gold import compare_months


def f(rule, total, fid=None, cbs="x", grade="critical"):
    """A finding stub: `cbs` = the per-tax Δ (None for a rule without one; "x" = same as the total)."""
    return {"finding_id": fid or f"id-{rule}", "rule_id": rule, "grade": grade,
            "delta_cbs": (None if cbs is None else D(str(total)) if cbs == "x" else D(str(cbs))),
            "delta_ibs_uf": None, "delta_ibs_mun": None, "delta_total": None if total is None else D(str(total))}


# ------------------------------------------------------------------------------------------------- lead finding
def test_lead_is_the_largest_absolute_delta_with_a_per_tax_delta():
    assert G.lead_finding([f("C01", "-5.40"), f("D02", "1.00"), f("B01", "5.40")])["rule_id"] == "B01"  # tie: rule id
    assert G.lead_finding([f("C01", "-5.40"), f("D02", "1.00")])["rule_id"] == "C01"
    assert G.lead_finding([f("C01", "-5.40", fid="b"), f("C01", "5.40", fid="a")])["finding_id"] == "a"


def test_d03_note_rules_and_rules_without_delta_never_lead():
    assert G.lead_finding([f("D03", "9.99", cbs=None), f("A01", None, cbs=None)]) is None
    assert G.lead_finding([f("E01", "50.00"), f("D02", "0.10")])["rule_id"] == "D02"


def test_grades_and_tax_at_stake():
    assert G.worst_grade(["minor", "critical", None, "major"]) == "critical"
    assert G.worst_grade([None]) is None
    assert G.grade_rank("weird") == len(G.GRADES)
    assert G.at_stake(D("5.40"), cancelled=False) == D("5.40")
    assert G.at_stake(D("-5.40"), cancelled=False) == D("0.00")          # over-declared: nothing at stake
    assert G.at_stake(D("5.40"), cancelled=True) == D("0.00")            # a cancelled note owes no tax
    assert G.at_stake(None, cancelled=False) == D("0.00")


def test_conferido_needs_every_prerequisite_and_says_which_failed():
    assert G.conferido(reconciled=True, audited=True, promoted=True, gold_reconciled=True) == (True, [])
    ok, why = G.conferido(reconciled=True, audited=False, promoted=False, gold_reconciled=False)
    assert not ok and why == ["not_audited", "rule_set_not_promoted", "gold_not_reconciled"]


def test_pending_runs_and_month_predicate():
    t = datetime(2026, 12, 7, tzinfo=UTC)
    runs = [{"audit_run_id": "b", "finished_at": t.replace(hour=2)}, {"audit_run_id": "a", "finished_at": t}]
    assert [r["audit_run_id"] for r in G.pending_runs(runs, set())] == ["a", "b"]
    assert G.pending_runs(runs, {"a", "b"}) == []
    assert G.month_predicate([202610, 199901, 202610]) == "_issue_month IN (199901, 202610)"
    with pytest.raises(ValueError):
        G.month_predicate([])


def test_serving_ddl_covers_every_serving_table_with_known_types():
    sql = "\n".join(G.serving_ddl())
    for table, pg in G.SERVING_TABLES.items():
        assert f"CREATE TABLE IF NOT EXISTS {pg} (" in sql
        assert all(t in G.PG_TYPES for _, t in G.serving_columns(table))
    assert [c for c, _ in G.serving_columns(G.ITEM_AUDIT_TABLE)] == [
        c for c, _ in G.ITEM_AUDIT_COLUMNS if c in G.ITEM_FLAGGED_COLUMNS]
    assert set(G.ITEM_FLAGGED_COLUMNS) <= {c for c, _ in G.ITEM_AUDIT_COLUMNS}


def test_compare_months_treats_a_missing_month_as_zeros():
    assert compare_months({199901: {"n": 3}}, {199901: {"n": 3}}, "x", [199901, 202610]) == []
    diff = compare_months({199901: {"n": 3}}, {}, "x", [199901])
    assert diff == [{"check": "x", "month": 199901, "measure": "n", "left": "3", "right": "0"}]
    assert compare_months({199901: {"v": D("1.00")}}, {199901: {"v": 1}}, "x", [199901]) == []


# ------------------------------------------------------------------------------------------------- recomputation
ITEM = {"vbc_ibscbs": D("1000.00"), "p_cbs": D("0.9000"), "v_cbs": D("9.00")}


def test_c01_reduction_in_force_at_the_declared_rate():
    got = GR.recompute("C01", ITEM, {"pRedAliqCBS": "60.0000"})
    assert got["cbs"] == D("-5.40") and got["ibs_uf"] is None and got["total"] == D("-5.40")   # 3.60 - 9.00


def test_deferral_and_refund():
    assert GR.recompute("C01", {**ITEM, "p_dif_cbs": D("10")}, {"pRedAliqCBS": "60"})["cbs"] == D("-5.76")  # 3.24-9
    assert GR.recompute("C01", {**ITEM, "v_devtrib_cbs": D("1")}, {"pRedAliqCBS": "60"})["cbs"] == D("-9.00")


def test_rate_base_amount_and_return_rules():
    assert GR.recompute("C02", {**ITEM, "p_cbs": D("0.9500"), "v_cbs": D("9.50")}, {"pCBS": "0.9000"})["cbs"] \
        == D("-0.50")
    assert GR.recompute("C03", ITEM, {"pAliqEfetCBS": "0.3600"})["cbs"] == D("-5.40")
    assert GR.recompute("C03", ITEM, {})["cbs"] == D("0.00")                    # no pAliqEfet: the declared rate
    assert GR.recompute("D01", ITEM, {"vBC": "1100.00"})["cbs"] == D("0.90")      # 9.90 - 9.00
    assert GR.recompute("D02", {**ITEM, "v_cbs": D("8.00")}, {})["cbs"] == D("1.00")
    assert GR.recompute("D02", {**ITEM, "p_cbs": None}, {})["total"] == D("0.00")  # no rate: not recomputed
    assert GR.recompute("F02", ITEM, {"peCBS": "0.3600"})["cbs"] == D("-5.40")
    assert GR.recompute("B01", {**ITEM, "v_cbs": D("3.60")}, {}, rates={"cbs": D("0.9000")})["cbs"] == D("5.40")
    assert GR.recompute("B02", ITEM, {}, rates={})["cbs"] is None                 # no reference rate


def test_sum_rules_d03_and_e01():
    got = GR.recompute("D03", {"v_ibs_uf": D("1.00"), "v_ibs_mun": D("0.50"), "v_ibs": D("1.40")}, {})
    assert got == {"cbs": None, "ibs_uf": None, "ibs_mun": None, "total": D("0.10")}
    got = GR.recompute("E01", {}, {}, note={"s_cbs": D("10.00"), "v_cbs": D("9.50"), "s_ibs_uf": D("1"),
                                            "v_ibs_uf": D("1"), "s_ibs_mun": None, "v_ibs_mun": D("0")})
    assert got["cbs"] == D("0.50") and got["ibs_uf"] == D("0.00") and got["ibs_mun"] is None
    assert got["total"] == D("0.50")


def test_rounding_is_half_up_like_spark():
    item = {"vbc_ibscbs": D("0.50"), "p_cbs": D("1.0000"), "v_cbs": D("0")}
    assert GR.recompute("D02", item, {})["cbs"] == D("0.01")                     # 0.005 -> 0.01, not 0.00


def test_a_rule_with_a_delta_and_no_formula_is_refused():
    with pytest.raises(KeyError):
        GR.recompute("Z99", ITEM, {})
    assert set(GR.FORMULAS) == {"B01", "B02", "C01", "C02", "C03", "D01", "D02", "D03", "E01", "F02"}


def test_every_catalog_rule_with_a_delta_has_a_formula():
    from pipelines.nfe import audit_model as A
    from pipelines.nfe import reference as R

    with_delta = {r["rule_id"] for r in A.rule_meta_rows(R.load_rule_set()) if r["has_delta"]}
    assert with_delta - {"F01"} <= set(GR.FORMULAS), "F01 has a Δ in the catalog but the engine computes none"


def test_compare_nulls_and_values():
    stored = {"delta_cbs": D("-5.40"), "delta_ibs_uf": None, "delta_ibs_mun": None, "delta_total": D("-5.40")}
    assert GR.compare(stored, {"cbs": D("-5.40"), "ibs_uf": None, "ibs_mun": None, "total": D("-5.40")}) == []
    assert GR.compare(stored, {"cbs": D("-5.41"), "ibs_uf": D("0"), "ibs_mun": None, "total": D("-5.40")}) \
        == ["cbs", "ibs_uf"]


def test_rate_on_respects_validity_and_version():
    rows = [{"tax": "cbs", "rate": D("0.9000"), "valid_from": date(2026, 1, 1), "valid_to": date(2026, 12, 31),
             "_valid_from_seq": 1, "_valid_to_seq": 3},
            {"tax": "cbs", "rate": D("0.8000"), "valid_from": date(2026, 1, 1), "valid_to": None,
             "_valid_from_seq": 3, "_valid_to_seq": None}]
    assert GR.rate_on(rows, "cbs", date(2026, 12, 31), 2) == D("0.9000")          # end date inclusive
    assert GR.rate_on(rows, "cbs", date(2027, 1, 1), 2) is None
    assert GR.rate_on(rows, "cbs", date(2026, 6, 1), 3) == D("0.8000")
    with pytest.raises(ValueError):
        GR.rate_on(rows + [{**rows[1], "rate": D("0.7")}], "cbs", date(2026, 6, 1), 3)


# ------------------------------------------------------------------------------------------------- serving copy
def _pg():
    try:
        import psycopg

        from pipelines.commons.settings import get_settings

        return psycopg.connect(get_settings().pg_dsn, autocommit=False)
    except Exception as exc:                                       # noqa: BLE001 - any connection problem
        pytest.skip(f"local Postgres not available: {exc}")


def _frames():
    import polars as pl

    from pipelines.nfe.nfe07_gold import _pl_type

    def empty(table):
        return pl.DataFrame(schema={n: _pl_type(t) for n, t in G.serving_columns(table)})

    frames = {t: empty(t) for t in G.SERVING_TABLES if t != G.GOLD_BUILD_TABLE}
    row = {n: None for n, _ in G.serving_columns(G.RISK_ISSUER_TABLE)}
    row.update(_issue_month=199901, emit_cnpj="11222333000181", emit_uf="GO", notes=2, items=3, findings=2,
               at_stake=D("5.40"), built_at="2026-12-07T10:00:00.000000-03:00")
    frames[G.RISK_ISSUER_TABLE] = pl.DataFrame([row], schema=frames[G.RISK_ISSUER_TABLE].schema)
    return frames


def _build_row():
    return {"_gold_run_id": "r1", "full_build": False, "months": [199901], "audit_run_ids": ["a1"], "batches": 1,
            "items": 3, "notes": 2, "findings": 2, "recomputed": 2, "recompute_mismatches": 0, "reconciled": True,
            "rule_set_version": "0.5.0", "rtc_seq": 7, "max_issue_date": date(2026, 9, 30), "serving_rows": {},
            "started_at": datetime(2026, 12, 7, 13, tzinfo=UTC),
            "finished_at": datetime(2026, 12, 7, 13, 1, tzinfo=UTC)}


def test_publish_serving_replaces_the_months_and_records_the_build():
    from pipelines.nfe.nfe07_gold import publish_serving

    conn = _pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('nfe_gold.risk_issuer_month') IS NOT NULL")
            existed = cur.fetchone()[0]
            if existed:
                cur.execute("SELECT count(*) FROM nfe_gold.risk_issuer_month WHERE _issue_month = 199901")
                pytest.skip("nfe_gold serving copy already holds real data for the test month") \
                    if cur.fetchone()[0] else None
        written = publish_serving(conn, _frames(), _build_row(), months=[199901], full=False)
        assert written["nfe_gold.risk_issuer_month"] == 1
        written = publish_serving(conn, _frames(), {**_build_row(), "_gold_run_id": "r2"}, months=[199901],
                                  full=False)                                  # rerun: replaced, not duplicated
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), sum(at_stake), max(built_at) FROM nfe_gold.risk_issuer_month "
                        "WHERE _issue_month = 199901")
            n, stake, built = cur.fetchone()
            assert (n, stake) == (1, D("5.40")) and built.utcoffset() is not None
            assert built == datetime(2026, 12, 7, 13, tzinfo=UTC)
            cur.execute("SELECT months, audit_run_ids, serving_rows->>'nfe_gold.risk_issuer_month' "
                        "FROM nfe_gold.gold_build WHERE _gold_run_id = 'r2'")
            assert cur.fetchone() == ("199901", "a1", "1")
    finally:
        conn.rollback()
        conn.close()
