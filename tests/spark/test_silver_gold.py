"""Silver typing/dedup and gold change events on local Spark, with bronze-shaped synthetic rows."""
import datetime as dt

import pytest

from pipelines.commons import scd2
from pipelines.commons.refmonth import RefMonth
from pipelines.rfb import rfb05_gold
from pipelines.rfb.contract import COLUMNS
from pipelines.rfb.silver_model import MODELS, dedup, transform

pytestmark = pytest.mark.spark
M1, M2 = RefMonth(2026, 8), RefMonth(2026, 9)


def bronze(spark, entity, rows):
    cols = COLUMNS[entity]
    data = [tuple(r.get(c, "") for c in cols) for r in rows]
    return spark.createDataFrame(data, ", ".join(f"{c} string" for c in cols))


def estab(**kw):
    base = {"cnpj_basico": "11222333", "cnpj_ordem": "0001", "cnpj_dv": "81", "identificador_matriz_filial": "1",
            "situacao_cadastral": "02", "data_situacao_cadastral": "20200101", "data_inicio_atividade": "20100515",
            "cnae_fiscal_principal": "6201501", "uf": "SP", "municipio": "7107", "cep": "1310100"}
    return {**base, **kw}


def test_estabelecimento_typing(spark, lake):
    df = bronze(spark, "estabelecimentos", [
        estab(nome_fantasia="LOJA\nCENTRO", logradouro="  RUA  ASUNCI\x1aN ", data_situacao_cadastral="0",
              cnae_fiscal_secundaria="4751201,4752100", correio_eletronico="A@B.COM"),
        estab(cnpj_basico="12ABC345", cnpj_ordem="01DE", cnpj_dv="35", data_inicio_atividade="20251301"),
    ])
    rows = {r["cnpj"]: r for r in transform("estabelecimentos", df).collect()}
    a, b = rows["11222333000181"], rows["12ABC34501DE35"]
    assert a["nome_fantasia"] == "LOJA CENTRO" and a["logradouro"] == "RUA ASUNCI?N"
    assert a["data_situacao_cadastral"] is None and a["data_inicio_atividade"] == dt.date(2010, 5, 15)
    assert a["cep"] == "01310100" and a["cnae_fiscal_secundaria"] == ["4751201", "4752100"]
    assert a["correio_eletronico"] == "a@b.com" and a["cnpj_dv_valido"] is True
    assert b["cnpj_dv_valido"] is True                      # alphanumeric CNPJ, official example 12.ABC.345/01DE-35
    assert b["data_inicio_atividade"] is None               # invalid date -> NULL (counted by the task)


def test_empresa_money_and_dedup(spark, lake):
    df = bronze(spark, "empresas", [
        {"cnpj_basico": "08314885", "razao_social": "X LTDA", "capital_social": "1000,50", "porte_empresa": "1"},
        {"cnpj_basico": "08314885", "razao_social": "X LTDA", "capital_social": "1000,50", "porte_empresa": "1"},
        {"cnpj_basico": "08314885", "razao_social": "X LTDA", "capital_social": "0,00", "porte_empresa": "1"},
        {"cnpj_basico": "00000001", "razao_social": "Y SA", "capital_social": "", "porte_empresa": ""},
    ])
    typed = transform("empresas", df)
    winners, losers, ranked = dedup(typed, MODELS["empresas"])
    assert ranked.count() == 3                               # one exact duplicate dropped
    w = {r["cnpj_basico"]: r for r in winners.collect()}
    assert str(w["08314885"]["capital_social"]) == "1000.50"  # dedup_order: highest capital wins
    assert w["08314885"]["porte_empresa"] == "01" and w["00000001"]["porte_empresa"] is None
    assert losers.count() == 1


def test_change_events_from_history(spark, lake):
    model = MODELS["estabelecimentos"]
    spec = model.spec()
    m1 = transform("estabelecimentos", bronze(spark, "estabelecimentos", [
        estab(nome_fantasia="A"), estab(cnpj_ordem="0002", cnpj_dv="62", nome_fantasia="FILIAL")]))
    m2 = transform("estabelecimentos", bronze(spark, "estabelecimentos", [
        estab(nome_fantasia="B", situacao_cadastral="08"),          # 2 attributes changed
        estab(cnpj_basico="99999999", nome_fantasia="NOVA")]))      # new; the filial disappeared
    scd2.ensure_table(spark, spec, m1.schema)
    scd2.apply_month(spark, spec, m1, M1, "r1")
    events_m1, baseline = rfb05_gold.change_events(spark, "estabelecimentos", M1)
    assert baseline is True and events_m1.count() == 0      # first month = baseline, no "inclusion" flood

    scd2.apply_month(spark, spec, m2, M2, "r2")
    ev, baseline = rfb05_gold.change_events(spark, "estabelecimentos", M2)
    got = sorted((r["tipo_evento"], r["atributo"], r["valor_anterior"], r["valor_novo"]) for r in ev.collect())
    assert baseline is False
    assert got == sorted([("ALTERACAO", "nome_fantasia", "A", "B"), ("ALTERACAO", "situacao_cadastral", "02", "08"),
                          ("EXCLUSAO", None, None, None), ("INCLUSAO", None, None, None)])


def test_dedup_estabelecimentos_with_array_and_dates(spark, lake):
    df = bronze(spark, "estabelecimentos", [
        estab(cnae_fiscal_secundaria="4751201,4752100", data_situacao_cadastral="20200101"),
        estab(cnae_fiscal_secundaria="4751201,4752100", data_situacao_cadastral="20200101"),   # exact duplicate
        estab(cnae_fiscal_secundaria="9999999", data_situacao_cadastral="20240101"),           # conflict, newer
    ])
    winners, losers, ranked = dedup(transform("estabelecimentos", df), MODELS["estabelecimentos"])
    assert ranked.count() == 2 and losers.count() == 1
    w = winners.collect()
    assert len(w) == 1 and w[0]["cnae_fiscal_secundaria"] == ["9999999"]   # newest data_situacao wins


def test_dedup_single_window_exact_dups_with_nulls_and_type1_tiebreak(spark, lake):
    df = bronze(spark, "estabelecimentos", [
        estab(telefone_1="22222222"), estab(telefone_1="22222222"), estab(telefone_1="22222222"),  # x3, many NULLs
        estab(telefone_1="11111111"),                       # differs only in a type-1 column: still a conflict
        estab(cnpj_ordem="0002", cnpj_dv="62"), estab(cnpj_ordem="0002", cnpj_dv="62"),            # x2, no conflict
    ])
    winners, losers, ranked = dedup(transform("estabelecimentos", df), MODELS["estabelecimentos"])
    assert ranked.count() == 3                               # 3 distinct rows (2 exact duplicates of the first dropped)
    assert {r["cnpj"] for r in winners.collect()} == {"11222333000181", "11222333000262"}
    w = {r["cnpj"]: r for r in winners.collect()}
    assert w["11222333000181"]["telefone_1"] == "11111111"   # total order: ties broken by every column, ascending
    assert [r["telefone_1"] for r in losers.collect()] == ["22222222"]


# --------------------------------------------------------------------------- rfb04: two Spark applications per month
class FakeTask:
    """What rfb04's phases use of a TaskRun: checks (with the real severities), counters, metrics, a logger."""

    def __init__(self):
        import logging

        self.log, self.task_id, self.checks, self.counts, self.extra_metrics = logging.getLogger("t"), "t", {}, {}, {}
        self.ctx = type("Ctx", (), {"run_id": "run"})()

    def check(self, name, passed, **kw):
        from pipelines.commons import dq

        self.checks[(name, kw.get("entity"))] = (passed, kw.get("observed"))
        if not passed and dq.severity_of(name) is dq.Severity.BLOCK:
            raise dq.BlockingCheckFailed(name, kw.get("message", ""))
        return passed

    def add(self, **kw):
        for k, v in kw.items():
            self.counts[k] = self.counts.get(k, 0) + (v or 0)

    def metric(self, **kw):
        self.extra_metrics.update(kw)


def test_silver_two_applications_over_two_months(spark, lake, tmp_path, monkeypatch):
    """stage_entity (dedup -> local Delta) then merge_entity (checks, quarantine, SCD2), as the task runs them in two
    Spark applications; the staged folder is removed by the caller and the history must be the expected one."""
    import shutil

    from pipelines.commons.ctrl import InMemoryCtrl
    from pipelines.commons.quarantine import Quarantine
    from pipelines.rfb import rfb04_silver

    monkeypatch.setenv("LAMBDA_SCRATCH_DIR", str(tmp_path / "scratch"))
    monkeypatch.setenv("RFB_START_MONTH", "2026-07")
    for db in ("rfb_bronze", "audit"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    spark.sql(f"CREATE DATABASE rfb_bronze LOCATION '{(lake / 'bronze').as_uri()}'")
    jul, aug = RefMonth(2026, 7), RefMonth(2026, 8)
    months = {
        jul: [estab(nome_fantasia="A"), estab(nome_fantasia="A"),                        # exact duplicate
              estab(cnpj_ordem="0002", cnpj_dv="62", nome_fantasia="FILIAL"),
              estab(cnpj_ordem="0002", cnpj_dv="62", nome_fantasia="OUTRA", data_situacao_cadastral="20190101")],
        aug: [estab(nome_fantasia="B"),                                                  # changed
              estab(cnpj_basico="99999999", nome_fantasia="NOVA")],                      # new; the filial is absent
    }
    ctrl, task = InMemoryCtrl(), FakeTask()
    quarantine = Quarantine(spark, bucket="audit").ensure()
    results = {}
    for ref, rows in months.items():
        df = bronze(spark, "estabelecimentos", rows)
        df.selectExpr("*", f"{ref.yyyymm} AS _ref_month").write.format("delta").mode("append") \
            .option("path", (lake / "bronze" / "estabelecimentos").as_uri()).saveAsTable("rfb_bronze.estabelecimentos")
        ctrl.set_watermark({"pipeline": "rfb", "layer": "bronze.estabelecimentos", "ref_month": ref.yyyymm,
                            "status": "DONE", "rows": len(rows), "run_id": "run"})
        stage = rfb04_silver.stage_dir("estabelecimentos", ref)
        staged = rfb04_silver.stage_entity(task, spark, ctrl, ref, "estabelecimentos", False, stage)
        results[ref] = rfb04_silver.merge_entity(task, spark, ctrl, quarantine, ref, "estabelecimentos", stage,
                                                 staged)
        assert sorted(p.name for p in stage.iterdir()) == ["ranked"]   # apply_month cleans its own staging
        shutil.rmtree(stage)

    assert results[jul]["exact_duplicates"] == 1 and results[jul]["conflicts"] == 1
    assert task.checks[("silver.conflicting_duplicates", "estabelecimentos")] == (True, 0)   # the last month (aug)
    assert spark.table("audit.quarantine").where(f"ref_month = {jul.yyyymm}").count() == 1
    a = results[aug]
    assert (a["new_keys"], a["changed_keys"], a["absent_keys"], a["current_rows"]) == (1, 1, 1, 2)
    hist = sorted((r["cnpj"], r["nome_fantasia"], r["valid_from"], r["valid_to"], r["change_type"], r["closed_reason"])
                  for r in spark.table("rfb_silver.estabelecimento_hist").collect())
    assert hist == sorted([
        ("11222333000181", "A", 202607, 202607, "NEW", "CHANGED"),
        ("11222333000181", "B", 202608, None, "CHANGED", None),
        ("11222333000262", "FILIAL", 202607, 202607, "NEW", "ABSENT"),   # the latest situation date won the conflict
        ("99999999000181", "NOVA", 202608, None, "NEW", None),
    ])
    assert ctrl.last_applied("rfb", "silver.estabelecimentos") == aug.yyyymm
    assert task.checks[("silver.key_churn", "estabelecimentos")] == (False, 0.5)    # 1 of 2 keys absent: WARN


def socio(**kw):
    base = {"cnpj_basico": "11222333", "identificador_socio": "1", "nome_socio": "HOLDING X LTDA",
            "cnpj_cpf_socio": "44555666000199", "qualificacao_socio": "22", "data_entrada_sociedade": "20150301",
            "faixa_etaria": "0"}
    return {**base, **kw}


def test_socio_pj_document_is_the_cnpj_basico(spark, lake):
    """The source cut a PJ partner's document from 14 to 8 digits in 2026-08: both shapes must give the same key, so
    the second month has no false EXCLUSAO + INCLUSAO. Masked CPFs and blank documents are kept as they are."""
    jul = transform("socios", bronze(spark, "socios", [
        socio(),                                                                          # PJ, 14 digits (until 07)
        socio(identificador_socio="2", nome_socio="FULANO", cnpj_cpf_socio="***123456**", faixa_etaria="5"),
        socio(identificador_socio="3", nome_socio="FOREIGN CO", cnpj_cpf_socio="")]))
    aug = transform("socios", bronze(spark, "socios", [
        socio(cnpj_cpf_socio="44555666"),                                                 # PJ, 8 digits (from 08)
        socio(identificador_socio="2", nome_socio="FULANO", cnpj_cpf_socio="***123456**", faixa_etaria="6"),
        socio(identificador_socio="3", nome_socio="FOREIGN CO", cnpj_cpf_socio="")]))
    assert sorted(r["cnpj_cpf_socio"] for r in jul.collect()) == ["", "***123456**", "44555666"]

    spec = MODELS["socios"].spec()
    scd2.ensure_table(spark, spec, jul.schema)
    scd2.apply_month(spark, spec, jul, RefMonth(2026, 7), "r1")
    m = scd2.apply_month(spark, spec, aug, RefMonth(2026, 8), "r2")
    assert (m["new_keys"], m["absent_keys"], m["changed_keys"], m["unchanged_keys"]) == (0, 0, 1, 2)   # aging only


def test_silver_reset_drops_history_files_and_watermarks(spark, lake):
    from pipelines.commons.ctrl import DeltaCtrl
    from pipelines.rfb import silver_reset

    spark.sql("DROP DATABASE IF EXISTS ctrl CASCADE")
    ctrl = DeltaCtrl(spark, bucket="ctrl").ensure()
    for layer, month in (("silver.socios", 202607), ("silver.socios", 202608), ("silver.empresas", 202608)):
        ctrl.set_watermark({"pipeline": "rfb", "layer": layer, "ref_month": month, "status": "DONE", "rows": 1,
                            "run_id": "r"})
    spec = MODELS["socios"].spec()
    df = transform("socios", bronze(spark, "socios", [socio()]))
    scd2.ensure_table(spark, spec, df.schema)
    scd2.apply_month(spark, spec, df, RefMonth(2026, 7), "r1")
    folder = lake / "silver" / "rfb" / "socio_hist"
    assert (folder / "_delta_log").is_dir()

    out = silver_reset.reset_entity(spark, ctrl, "socios")
    assert out["versions"] == 1 and out["files_deleted"] is True and out["watermarks_deleted"] == [202607, 202608]
    assert not spark.catalog.tableExists(spec.table) and not folder.exists()
    assert ctrl.last_applied("rfb", "silver.socios") is None
    assert ctrl.last_applied("rfb", "silver.empresas") == 202608                      # other entities untouched

    again = silver_reset.reset_entity(spark, ctrl, "socios")                          # idempotent
    assert again["versions"] is None and again["files_deleted"] is False and again["watermarks_deleted"] == []
