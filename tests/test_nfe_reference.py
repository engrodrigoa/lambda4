"""NF-e reference (milestone 3, ADR 0014): SCD2 by RTC table version, digests, the rule set content hash and its lock,
the CFOP seed and the rate seed SQL. Pure Python: the Spark side is tests/spark/test_nfe_reference.py."""
import copy
import datetime as dt
import re

import pytest
import yaml

from pipelines.nfe import reference as R

NOW = dt.datetime(2026, 12, 6, 12, 0, tzinfo=dt.UTC)
VERSION = R.load_rule_set()["catalog"]["rule_set_version"]
COLS = ["pere_id", "pere_cltr_id", "pere_valor", "pere_fim_vigencia"]


def _apply(history, snapshot, seq, sha="s"):
    return R.apply_snapshot(history, snapshot, key="pere_id", data_cols=COLS, seq=seq, sha=sha, run_id="r", now=NOW)


def _rows(*vals):
    return [{"pere_id": i, "pere_cltr_id": c, "pere_valor": v, "pere_fim_vigencia": None} for i, c, v in vals]


def test_scd2_first_version_then_change_absence_and_return():
    v1 = _apply([], _rows((1, 49, 60.0), (2, 98, 60.0), (3, 1, 0.0)), seq=1, sha="a")
    assert (v1.new, v1.changed, v1.closed_absent, v1.unchanged) == (3, 0, 0, 0)
    assert {r["_valid_from_seq"] for r in v1.rows} == {1} and all(r["_valid_to_seq"] is None for r in v1.rows)

    v2 = _apply(v1.rows, _rows((1, 49, 40.0), (2, 98, 60.0), (4, 49, 0.0)), seq=5, sha="b")   # gap 1 -> 5 is fine
    assert (v2.new, v2.changed, v2.closed_absent, v2.unchanged) == (1, 1, 1, 1)
    by = {(r["pere_id"], r["_valid_from_seq"]): r for r in v2.rows}
    assert by[(1, 1)]["_valid_to_seq"] == 5 and by[(1, 1)]["_closed_reason"] == "CHANGED"
    assert by[(1, 5)]["pere_valor"] == 40.0 and by[(1, 5)]["_change"] == "CHANGED" and by[(1, 5)]["_rtc_sha"] == "b"
    assert by[(3, 1)]["_valid_to_seq"] == 5 and by[(3, 1)]["_closed_reason"] == "ABSENT"
    assert by[(2, 1)]["_valid_to_seq"] is None and by[(2, 1)]["_rtc_sha"] == "a"     # unchanged keeps its version

    def as_of(rows, s):
        return sorted((r["pere_id"], r["pere_valor"]) for r in rows
                      if r["_valid_from_seq"] <= s and (r["_valid_to_seq"] is None or r["_valid_to_seq"] > s))
    assert as_of(v2.rows, 1) == [(1, 60.0), (2, 60.0), (3, 0.0)]
    assert as_of(v2.rows, 5) == [(1, 40.0), (2, 60.0), (4, 0.0)]

    v3 = _apply(v2.rows, _rows((1, 49, 40.0), (2, 98, 60.0), (3, 1, 0.0), (4, 49, 0.0)), seq=6)
    assert (v3.new, v3.changed, v3.closed_absent) == (1, 0, 0)                 # a key that comes back is NEW again
    assert len([r for r in v3.rows if r["pere_id"] == 3]) == 2


def test_scd2_refuses_old_versions_and_bad_keys():
    v1 = _apply([], _rows((1, 49, 60.0)), seq=3)
    with pytest.raises(R.ReferenceModelError, match="not after"):
        _apply(v1.rows, _rows((1, 49, 60.0)), seq=3)
    with pytest.raises(R.ReferenceModelError, match="repeated"):
        _apply([], _rows((1, 49, 60.0), (1, 98, 60.0)), seq=1)
    with pytest.raises(R.ReferenceModelError, match="NULL"):
        _apply([], _rows((None, 49, 60.0)), seq=1)


def test_row_hash_ignores_nulls_and_digest_ignores_order():
    a = {"pere_id": 1, "pere_cltr_id": 49, "pere_valor": 60.0, "pere_fim_vigencia": None}
    assert R.row_hash(a, COLS) == R.row_hash({**a, "new_col": None}, COLS + ["new_col"])   # a column added empty
    assert R.row_hash(a, COLS) != R.row_hash({**a, "pere_valor": 40.0}, COLS)
    rows = _rows((1, 49, 60.0), (2, 98, 60.0))
    assert R.table_digest(rows, "pere_id", COLS) == R.table_digest(rows[::-1], "pere_id", COLS)
    assert R.table_digest(rows, "pere_id", COLS) != R.table_digest(rows[:1], "pere_id", COLS)


def test_schema_ddl_maps_types_and_refuses_unknown_ones():
    ddl = R.spark_schema_ddl([("pere_id", "bigint"), ("pere_valor", "double precision"), ("x", "text")])
    assert ddl.startswith("`pere_id` bigint, `pere_valor` double, `x` string, `_valid_from_seq` bigint")
    with pytest.raises(R.ReferenceModelError, match="numeric"):
        R.spark_schema_ddl([("v", "numeric")])


def test_rule_set_is_locked_and_the_lock_follows_the_content():
    rs = R.load_rule_set()
    version, sha = rs["catalog"]["rule_set_version"], R.rule_set_sha(rs)
    assert R.read_lock().get(version) == sha, (
        f"catalog.yml or a seed changed without a new rule_set_version: bump it, then run "
        f"`python -m pipelines.nfe.reference` to pin {version} (content {sha[:12]})")
    changed = copy.deepcopy(rs)
    changed["seeds"]["cfop_cst"]["groups"][0]["cfop"] = "^3[0-9]{3}$|^5949$"
    assert R.rule_set_sha(changed) != sha


def test_comments_do_not_change_the_rule_set_sha():
    text = R.CATALOG_FILE.read_text(encoding="utf-8")
    rs = R.load_rule_set()
    other = {"catalog": yaml.safe_load("# a new comment line\n" + text.replace("\nrules:", "\n# here too\nrules:")),
             "seeds": rs["seeds"]}
    assert R.rule_set_sha(other) == R.rule_set_sha(rs)


def test_catalog_reads_name_tables_the_reference_creates():
    rs = R.load_rule_set()
    reads = {t for r in rs["catalog"]["rules"] for t in r["reads"] if t.startswith("nfe_ref.")}
    assert reads <= R.known_tables(), reads - R.known_tables()
    assert {R.delta_table(t) for t in R.RTC_TABLES} <= reads | {R.delta_table("tributo"),
                                                                 R.delta_table("aliquota_referencia")}


def test_cfop_seed_starts_with_imports_only():
    rows = R.cfop_seed_rows(R.load_rule_set(), "sha", "r", NOW)
    assert [r["cfop_group"] for r in rows] == ["importacao_bens"]
    pat = re.compile(rows[0]["cfop_pattern"])
    assert all(pat.match(c) for c in ("3101", "3102", "3949")) and not any(pat.match(c) for c in ("1102", "5102",
                                                                                                    "6102", "31020"))
    assert rows[0]["allowed_on_dfe"] == "Duimp" and rows[0]["tp_nf"] == "0" and rows[0]["rule_set_version"] == VERSION


def test_catalog_rows_carry_the_set_version_and_sha():
    rows = R.catalog_rows(R.load_rule_set(), "abc", "r", NOW)
    assert len(rows) == 18 and {r["rule_set_version"] for r in rows} == {VERSION}
    f01 = next(r for r in rows if r["rule_id"] == "F01")
    assert f01["has_delta"] is False and "Duimp" in f01["check_text"] and f01["rule_set_sha"] == "abc"


def test_rate_seed_sql_takes_provisions_from_the_catalog_only():
    rs = R.load_rule_set()
    sql = R.rate_seed_sql(rs)
    assert "('cbs', DATE'2026-01-01', DATE'2026-12-31', 'lc214:art.346')" in sql
    assert "('ibs_mun', DATE'2027-01-01', DATE'2028-12-31', 'lc214:art.344')" in sql
    bad = copy.deepcopy(rs)
    bad["catalog"]["rate_provisions"][0]["provision"] = "x'); DROP TABLE t; --"
    with pytest.raises(ValueError, match="rate_provisions"):
        R.rate_seed_sql(bad)
