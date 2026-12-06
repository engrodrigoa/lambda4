"""NF-e reference sync on local Spark + Delta (milestone 3): the RTC mirror as SCD2 by table version, parity, the rate
seed view, the rule set and its BLOCKs. The Postgres snapshot is injected (`source=`), shaped as read_rtc returns it."""
import copy
import datetime as dt

import pytest

from pipelines.commons.task import EXIT_FAILED, EXIT_OK, EXIT_SKIPPED, run_task
from pipelines.nfe import reference as R
from pipelines.nfe.contract import PIPELINE
from pipelines.nfe.nfe05_ref_sync import run_sync

pytestmark = pytest.mark.spark
NOW = dt.datetime(2026, 12, 6, 15, 0, tzinfo=dt.UTC)
INT, TXT, DBL = "bigint", "text", "double precision"


def _table(cols, rows):
    names = [c for c, _ in cols]
    return cols, [dict(zip(names, r, strict=True)) for r in rows]


def snapshot(carga_id=1, sha="a" * 40, reducao=60.0, drop_ncm=False):
    t = {
        "classificacao_tributaria": _table(
            [("cltr_id", INT), ("cltr_cd", TXT), ("cltr_sitr_id", INT), ("cltr_inicio_vigencia", TXT),
             ("cltr_fim_vigencia", TXT)],
            [(1, "000001", 1, "2026-01-01", None), (49, "200038", 4, "2026-01-01", None)]),
        "situacao_tributaria": _table([("sitr_id", INT), ("sitr_cd", TXT)], [(1, "000"), (4, "200")]),
        "tipo_dfe": _table([("tpdf_id", INT), ("tpdf_sigla", TXT)], [(2, "NF-e"), (18, "Duimp")]),
        "tipo_dfe_classificacao": _table([("tdcl_id", INT), ("tdcl_cltr_id", INT), ("tdcl_tpdf_id", INT)],
                                         [(1, 1, 2), (92, 49, 2), (389, 49, 18)]),
        "ncm_aplicavel": _table([("ncma_id", INT), ("ncma_ncm_cd", TXT), ("ncma_cltr_id", INT)],
                                [(101, "31", 49)] + ([] if drop_ncm else [(102, "3808", 49)])),
        "excecao_ncm_aplicavel": _table([("encm_id", INT), ("encm_ncm_cd", TXT)], []),
        "anexo": _table([("anxo_id", INT), ("anxo_numero", TXT)], [(262, "IX")]),
        "percentual_reducao": _table([("pere_id", INT), ("pere_cltr_id", INT), ("pere_tbto_id", INT),
                                      ("pere_valor", DBL)], [(145, 49, 2, reducao), (146, 49, 3, 60.0)]),
        "tratamento_classificacao": _table([("trcl_id", INT), ("trcl_cltr_id", INT)], [(49, 49)]),
        "tratamento_tributario": _table([("trtr_id", INT), ("trtr_descricao", TXT)], [(13, "Alíquota reduzida")]),
        "tributo": _table([("tbto_id", INT), ("tbto_sigla", TXT)], [(2, "CBS"), (3, "IBSUF"), (4, "IBSMun")]),
        "aliquota_referencia": _table(
            [("alre_id", INT), ("alre_valor", DBL), ("alre_inicio_vigencia", TXT), ("alre_fim_vigencia", TXT),
             ("alre_tbto_id", INT)],
            [(1, 0.9, "2026-01-01", "2026-12-31", 2), (2, 0.1, "2026-01-01", "2026-12-31", 3),
             (3, 0.0, "2026-01-01", "2026-12-31", 4)]),
    }
    counts = {k.upper(): len(r) for k, (_, r) in t.items()}
    version = {"carga_id": carga_id, "sha": sha, "contract_version": 3, "release": "1.7.3",
               "database_version": "V0074", "loaded_at": NOW, "row_counts": counts}
    return version, t


@pytest.fixture
def env(lake, spark):
    spark.sql("DROP DATABASE IF EXISTS nfe_ref CASCADE")
    yield spark
    # the lake folder goes with the test: a database left in the session catalog would point other tests' table
    # listings (the NF-e storage budget lists every nfe_* table) at files that no longer exist
    spark.sql("DROP DATABASE IF EXISTS nfe_ref CASCADE")


def _sync(spark, source, rule_set=None):
    return run_task(lambda t: run_sync(t, spark, source=source, rule_set=rule_set, now=NOW),
                    pipeline=PIPELINE, task_id="t", layer="silver")


def test_first_version_mirrors_every_table_and_the_rate_seed(env):
    spark = env
    assert _sync(spark, snapshot()) == EXIT_OK
    assert spark.table(R.delta_table("percentual_reducao")).where("_valid_to_seq IS NULL").count() == 2
    v = spark.table(R.VERSION_TABLE).collect()
    assert [(r["_rtc_seq"], r["changes"]["percentual_reducao.new"]) for r in v] == [(1, 2)]
    rates = {(r["tax"], float(r["rate"]), r["provision"]) for r in spark.table(R.RATE_SEED_VIEW).collect()}
    assert rates == {("cbs", 0.9, "lc214:art.346"), ("ibs_uf", 0.1, "lc214:art.343"),
                     ("ibs_mun", 0.0, "lc214:art.343")}
    rs = spark.table(R.RULE_SET_TABLE).collect()
    version = R.load_rule_set()["catalog"]["rule_set_version"]
    assert [(r["rule_set_version"], r["promoted"], r["rules"]) for r in rs] == [(version, False, 18)]
    assert spark.table(R.RULE_CATALOG_TABLE).count() == 18
    assert spark.table(R.CFOP_SEED_TABLE).first()["allowed_on_dfe"] == "Duimp"

    assert _sync(spark, snapshot()) == EXIT_SKIPPED                     # nothing new: parity checked, exit 99


def test_new_version_closes_changed_and_absent_rows_and_keeps_history(env):
    spark = env
    assert _sync(spark, snapshot()) == EXIT_OK
    assert _sync(spark, snapshot(carga_id=4, sha="b" * 40, reducao=40.0, drop_ncm=True)) == EXIT_OK
    pr = {(r["pere_id"], r["_valid_from_seq"]): r for r in spark.table(R.delta_table("percentual_reducao")).collect()}
    assert pr[(145, 1)]["_valid_to_seq"] == 4 and pr[(145, 4)]["pere_valor"] == 40.0
    assert pr[(146, 1)]["_valid_to_seq"] is None                          # unchanged row keeps its first version
    ncm = {r["ncma_id"]: (r["_valid_to_seq"], r["_closed_reason"])
           for r in spark.table(R.delta_table("ncm_aplicavel")).collect()}
    assert ncm[102] == (4, "ABSENT") and ncm[101] == (None, None)
    # the scope of a re-audit: rows born or closed by the new version
    touched = spark.table(R.delta_table("percentual_reducao")).where("_valid_from_seq = 4 OR _valid_to_seq = 4")
    assert touched.count() == 2
    assert [r["_rtc_seq"] for r in spark.table(R.VERSION_TABLE).orderBy("_rtc_seq").collect()] == [1, 4]


def test_broken_snapshot_blocks_before_any_write(env):
    spark = env
    version, tables = snapshot()
    version["row_counts"]["PERCENTUAL_REDUCAO"] = 3                       # the load recorded another count
    assert _sync(spark, (version, tables)) == EXIT_FAILED
    assert not spark.catalog.tableExists(R.VERSION_TABLE)
    assert not spark.catalog.tableExists(R.delta_table("percentual_reducao"))


def test_older_version_and_unbumped_rule_set_block(env):
    spark = env
    assert _sync(spark, snapshot(carga_id=5)) == EXIT_OK
    assert _sync(spark, snapshot(carga_id=3)) == EXIT_FAILED            # ctrl went backwards
    edited = copy.deepcopy(R.load_rule_set())
    edited["catalog"]["rules"][0]["grade"] = "minor"                      # content changed, version kept
    assert _sync(spark, snapshot(carga_id=6), rule_set=edited) == EXIT_FAILED
    assert spark.table(R.RULE_SET_TABLE).count() == 1


def test_parity_blocks_when_the_mirror_drifts(env):
    spark = env
    assert _sync(spark, snapshot()) == EXIT_OK
    spark.sql(f"UPDATE {R.delta_table('tributo')} SET tbto_sigla = 'XX' WHERE tbto_id = 2")    # someone edits Delta
    assert _sync(spark, snapshot()) == EXIT_FAILED
