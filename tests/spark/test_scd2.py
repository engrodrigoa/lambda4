"""SCD2 engine on local Spark + Delta: baseline, change, type 1, absence, as-of, rollback and re-apply."""
import pytest

from pipelines.commons import scd2
from pipelines.commons.refmonth import RefMonth

pytestmark = pytest.mark.spark
M1, M2 = RefMonth(2026, 1), RefMonth(2026, 2)
SCHEMA = "id string, name string, city string, phone string"


def _spec(lake):
    return scd2.Scd2Spec(table="t.people_hist", location=(lake / "t" / "people_hist").as_uri(), key_cols=("id",),
                         tracked_cols=("name", "city"), type1_cols=("phone",))


def _state(spark):
    rows = spark.table("t.people_hist").select("id", "name", "phone", "valid_from", "valid_to", "is_current",
                                               "change_type", "closed_reason").collect()
    return sorted(tuple(r) for r in rows)


def test_scd2_lifecycle(spark, lake):
    spec = _spec(lake)
    m1 = spark.createDataFrame([("1", "ANA", "SP", "111"), ("2", "BETO", "RJ", "222"), ("3", "CAIO", "MG", None)],
                               SCHEMA)
    scd2.ensure_table(spark, spec, m1.schema)
    r1 = scd2.apply_month(spark, spec, m1, M1, "run_m1")
    assert (r1["new_keys"], r1["changed_keys"], r1["absent_keys"]) == (3, 0, 0)

    m2 = spark.createDataFrame([("1", "ANA MARIA", "SP", "111"),      # tracked change -> new version
                                ("2", "BETO", "RJ", "999"),           # type-1 change -> in place
                                ("4", "DUDA", "BA", "444")],          # new key; key 3 is absent
                               SCHEMA)
    r2 = scd2.apply_month(spark, spec, m2, M2, "run_m2")
    assert (r2["new_keys"], r2["changed_keys"], r2["absent_keys"], r2["type1_updates"], r2["unchanged_keys"]) \
        == (1, 1, 1, 1, 0)

    state = _state(spark)
    assert ("1", "ANA", "111", 202601, 202601, False, "NEW", "CHANGED") in state
    assert ("1", "ANA MARIA", "111", 202602, None, True, "CHANGED", None) in state
    assert ("2", "BETO", "999", 202601, None, True, "NEW", None) in state          # no new version for type 1
    assert ("3", "CAIO", None, 202601, 202601, False, "NEW", "ABSENT") in state
    assert ("4", "DUDA", "444", 202602, None, True, "NEW", None) in state
    assert len(state) == 5

    asof1 = {r["id"]: r["name"] for r in scd2.as_of(spark, spec.table, M1).collect()}
    asof2 = {r["id"]: r["name"] for r in scd2.as_of(spark, spec.table, M2).collect()}
    assert asof1 == {"1": "ANA", "2": "BETO", "3": "CAIO"}
    assert asof2 == {"1": "ANA MARIA", "2": "BETO", "4": "DUDA"}

    # re-running the last month is idempotent: rollback + apply gives the same history
    rb = scd2.rollback(spark, spec, M2)
    assert rb == {"deleted_versions": 2, "reopened_versions": 2}
    assert {r["id"] for r in spark.table(spec.table).where("is_current").collect()} == {"1", "2", "3"}
    scd2.apply_month(spark, spec, m2, M2, "run_m2_again")
    assert _state(spark) == state


def test_null_safe_hash_and_unknown_columns(spark, lake):
    spec = _spec(lake)
    df = spark.createDataFrame([("1", None, "SP", None), ("2", "SP", None, None)], SCHEMA)
    hashes = [r["row_hash"] for r in scd2.prepare_source(df, spec).orderBy("id").collect()]
    assert hashes[0] != hashes[1]                       # (NULL, 'SP') vs ('SP', NULL)
    with pytest.raises(KeyError):
        scd2.prepare_source(df.withColumn("extra", df.id), spec)


def test_rollback_refuses_older_month(spark, lake):
    spec = _spec(lake)
    df = spark.createDataFrame([("1", "ANA", "SP", "1")], SCHEMA)
    scd2.ensure_table(spark, spec, df.schema)
    scd2.apply_month(spark, spec, df, M1, "r1")
    scd2.apply_month(spark, spec, df, M2, "r2")
    with pytest.raises(RuntimeError):
        scd2.rollback(spark, spec, M1)


# --------------------------------------------------------------------------- crash safety
class Killed(BaseException):
    """Not an Exception: like a SIGKILL, no `except Exception` cleanup may run."""


class KillAfter:
    """Spark session that commits the first statement starting with `verb` and then dies."""

    def __init__(self, spark, verb):
        self._spark, self._verb = spark, verb

    def sql(self, query):
        out = self._spark.sql(query)
        if query.strip().startswith(self._verb):
            raise Killed(self._verb)
        return out

    def __getattr__(self, name):
        return getattr(self._spark, name)


def _months(spark):
    m1 = spark.createDataFrame([("1", "ANA", "SP", "1"), ("2", "BETO", "RJ", "2"), ("3", "CAIO", "MG", "3")], SCHEMA)
    m2 = spark.createDataFrame([("1", "ANA MARIA", "SP", "1"), ("2", "BETO", "RJ", "9"), ("4", "DUDA", "BA", "4")],
                               SCHEMA)
    return m1, m2


def _attempt(spark, spec, df, ref, reapply=False):
    """What rfb04_silver does for one attempt of a month."""
    scd2.prepare_month(spark, spec, ref, reapply=reapply)
    return scd2.apply_month(spark, spec, df, ref, "run")


def _clean_history(spark, spec, m1, m2):
    scd2.ensure_table(spark, spec, m1.schema)
    _attempt(spark, spec, m1, M1)
    _attempt(spark, spec, m2, M2)
    return _state(spark)


# (first attempt dies here, second attempt dies here): the third one must rebuild the same history
@pytest.mark.parametrize("kills", [
    ["ALTER"],                # marker written, MERGE not started
    ["MERGE"],                # MERGE committed, last_month not updated
    ["MERGE", "ALTER"],       # ... and the retry dies at each step of the rollback
    ["MERGE", "DELETE"],
    ["MERGE", "UPDATE"],
])
def test_retry_after_a_crash_rebuilds_the_same_history(spark, lake, kills):
    spec = _spec(lake)
    m1, m2 = _months(spark)
    scd2.ensure_table(spark, spec, m1.schema)
    _attempt(spark, spec, m1, M1)
    for verb in kills:
        with pytest.raises(Killed):
            _attempt(KillAfter(spark, verb), spec, m2, M2)
        assert scd2.month_props(spark, spec)[1] == M2.yyyymm       # the marker survived the crash
    _attempt(spark, spec, m2, M2)
    got = _state(spark)
    assert scd2.month_props(spark, spec) == (M2.yyyymm, None)

    spark.sql(f"DROP TABLE {spec.table}")
    clean = scd2.Scd2Spec(**{**spec.__dict__, "location": spec.location + "_clean"})
    assert got == _clean_history(spark, clean, m1, m2)


@pytest.mark.parametrize("verb", ["ALTER", "DELETE", "UPDATE"])
def test_rerun_of_a_complete_month_survives_a_crash_in_the_rollback(spark, lake, verb):
    """The month was DONE; its re-run dies inside the rollback. The watermark is RUNNING by then: no reapply flag."""
    spec = _spec(lake)
    m1, m2 = _months(spark)
    expected = _clean_history(spark, spec, m1, m2)
    with pytest.raises(Killed):
        _attempt(KillAfter(spark, verb), spec, m2, M2, reapply=True)
    _attempt(spark, spec, m2, M2)
    assert _state(spark) == expected
    assert scd2.month_props(spark, spec) == (M2.yyyymm, None)


@pytest.mark.parametrize("kills", [["MERGE"], ["MERGE", "DELETE"]])
def test_baseline_month_survives_a_crash(spark, lake, kills):
    spec = _spec(lake)
    m1, m2 = _months(spark)
    scd2.ensure_table(spark, spec, m1.schema)
    for verb in kills:
        with pytest.raises(Killed):
            _attempt(KillAfter(spark, verb), spec, m1, M1)
    _attempt(spark, spec, m1, M1)
    assert scd2.month_props(spark, spec) == (M1.yyyymm, None)
    # undoing the baseline leaves an empty table with no "last month": the baseline can be applied again
    scd2.rollback(spark, spec, M1)
    assert scd2.month_props(spark, spec) == (None, None) and spark.table(spec.table).count() == 0


def test_interrupted_month_blocks_every_other_month(spark, lake):
    spec = _spec(lake)
    m1, m2 = _months(spark)
    scd2.ensure_table(spark, spec, m1.schema)
    _attempt(spark, spec, m1, M1)
    with pytest.raises(Killed):
        _attempt(KillAfter(spark, "MERGE"), spec, m2, M2)
    with pytest.raises(RuntimeError, match="interrupted"):
        scd2.rollback(spark, spec, M1)
    with pytest.raises(RuntimeError, match="interrupted"):
        _attempt(spark, spec, m2, M2.next())
    with pytest.raises(RuntimeError, match="interrupted"):
        scd2.apply_month(spark, spec, m2, M2, "run")                # prepare_month is mandatory


def test_apply_refuses_a_month_already_applied(spark, lake):
    spec = _spec(lake)
    m1, m2 = _months(spark)
    expected = _clean_history(spark, spec, m1, m2)
    for ref in (M1, M2):
        with pytest.raises(RuntimeError, match="already applied"):
            scd2.apply_month(spark, spec, m2, ref, "run")
    assert _state(spark) == expected


# --------------------------------------------------------------------------- staged inputs (scratch disk)
@pytest.mark.parametrize("dies", [False, True])
def test_staged_inputs_are_removed_and_the_session_conf_restored(spark, lake, tmp_path, dies):
    spec = _spec(lake)
    m1, m2 = _months(spark)
    stage = tmp_path / "stage"
    stage.mkdir()
    scd2.ensure_table(spark, spec, m1.schema)
    _attempt(spark, spec, m1, M1)
    scd2.prepare_month(spark, spec, M2)
    session = KillAfter(spark, "MERGE") if dies else spark
    try:
        r = scd2.apply_month(session, spec, m2, M2, "run", stage_dir=stage)
        assert (r["changed_keys"], r["new_keys"], r["absent_keys"], r["type1_updates"]) == (1, 1, 1, 1)
    except Killed:
        assert dies
    assert list(stage.iterdir()) == []                                  # the caller's folder stays, empty
    assert spark.conf.get(scd2.MATERIALIZE_SOURCE_CONF, None) is None     # 'none' only around our MERGE
    assert spark.catalog.tableExists("_scd2_staged") is False


# --------------------------------------------------------------------------- deletion vectors (ADR 0011)
def _merge_metrics(spark):
    history = spark.sql("DESCRIBE HISTORY t.people_hist").where("operation = 'MERGE'")
    return history.orderBy("version", ascending=False).first()["operationMetrics"]


def _months_with_untouched_rows(spark):
    """The two months plus 20 keys that never change, in one file: a file whose rows are ALL touched is simply
    removed (nothing to mark), so deletion vectors only show up when a file keeps untouched rows, as in real data."""
    m1, m2 = _months(spark)
    same = spark.createDataFrame([(f"k{i:02d}", "X", "SP", "0") for i in range(20)], SCHEMA)
    return m1.unionByName(same).coalesce(1), m2.unionByName(same).coalesce(1)


def test_monthly_merge_writes_only_touched_rows_with_deletion_vectors(spark, lake):
    spec = _spec(lake)
    m1, m2 = _months_with_untouched_rows(spark)
    scd2.ensure_table(spark, spec, m1.schema)
    assert "deletionVectors" in spark.sql("DESCRIBE DETAIL t.people_hist").first()["tableFeatures"]
    _attempt(spark, spec, m1, M1)
    _attempt(spark, spec, m2, M2)
    m = _merge_metrics(spark)
    assert int(m["numTargetDeletionVectorsAdded"]) > 0 and int(m["numTargetRowsCopied"]) == 0


def test_a_table_created_before_adr_0011_is_upgraded_with_its_history(spark, lake):
    spec = _spec(lake)
    m1, m2 = _months_with_untouched_rows(spark)
    scd2.ensure_table(spark, spec, m1.schema)
    spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES ('{scd2.DELETION_VECTORS_PROP}' = 'false')")
    _attempt(spark, spec, m1, M1)                   # the baseline, written without deletion vectors (like 2026-07)
    before = _state(spark)
    scd2.ensure_table(spark, spec, m1.schema)       # what the next month's task does first
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {spec.table}").collect()}
    assert props[scd2.DELETION_VECTORS_PROP] == "true" and props[scd2.LAST_MONTH_PROP] == str(M1.yyyymm)
    assert _state(spark) == before
    _attempt(spark, spec, m2, M2)
    assert int(_merge_metrics(spark)["numTargetDeletionVectorsAdded"]) > 0
