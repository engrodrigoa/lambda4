"""rfb04 - bronze month -> silver: typed, cleaned, deduplicated, and applied as SCD2 history (Delta MERGE).

    python -m pipelines.rfb.rfb04_silver --ref-month 2026-09 --entity estabelecimentos
    python -m pipelines.rfb.rfb04_silver --ref-month 2026-09 --entity domains        # SCD1 snapshot tables

Tables (database rfb_silver, s3a://silver/rfb/):
    estabelecimento_hist  key cnpj (14)                       contacts are type 1 (overwritten, no new version)
    empresa_hist          key cnpj_basico
    simples_hist          key cnpj_basico
    socio_hist            key cnpj_basico + identificador_socio + cnpj_cpf_socio + nome_socio
                          (a PJ partner's document is its 8-digit cnpj_basico: silver_model.socio_document)
    cnae, motivo_situacao, municipio, natureza_juridica, pais, qualificacao_socio   (SCD1: current list)

Two Spark applications per SCD2 entity (ADR 0005, amendment): `-dedup` writes the deduplicated rows to a local Delta
stage (/srv/scratch/rfb-stage/<entity>-YYYYMM); `-merge` checks them, quarantines conflicts and applies the MERGE.
A Spark application's scratch (shuffle, spill) is deleted when it stops: in one application, the dedup shuffle and two
caches stayed on the SSD during the MERGE (82 GiB for estabelecimentos in 2026-07, the baseline month).

Month ordering (BLOCK silver.month_order), from ctrl.layer_watermark `silver.<entity>`:
    first load (no watermark)        -> apply M only if M == RFB_START_MONTH (every key is NEW: the baseline)
    M == last applied + 1            -> apply M
    M == last applied                -> re-run: rollback(M) then apply M (idempotent)
    the table holds M, or part of it, but the watermark does not (crash) -> rollback(M) then apply
    (the table marks the month in progress before changing a row: see pipelines/commons/scd2.py)
    anything else (gap or past month) -> BLOCK; use --allow-gap only for a month the Receita never published
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from pipelines.commons import scd2
from pipelines.commons.ctrl import DeltaCtrl
from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.refmonth import RefMonth
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import DELTA_OPTIMIZED_WRITES, spark_session
from pipelines.commons.task import TaskRun, run_task
from pipelines.rfb.contract import expand_entities
from pipelines.rfb.month_order import decide_order, start_month
from pipelines.rfb.silver_model import (
    DOMAIN_TABLES,
    MODELS,
    SILVER_DB,
    bronze_partition,
    dedup,
    invalid_date,
    transform,
    transform_domain,
)

PIPELINE = "rfb"
CHANGE_RATE_MAX = 0.20          # silver.change_rate: >20 % of keys changing in one month is an anomaly signal
KEY_CHURN_MAX = 0.02            # silver.key_churn: >2 % of last month's keys absent = suspect a key format change
#                                 (socios 2026-08: 2.9 % before the PJ document fix, ~0.3 % after; others ~0 %)
INVALID_DATE_RATE_MAX = 0.001
DV_INVALID_RATE_MAX = 0.001
SPARK_CONF = {
    "spark.sql.parquet.compression.codec": "zstd",
    # dedup window: 96 partitions of ~160 MB spilled in the sort; 192 (~80 MB) removes most of it (ADR 0005, measured
    # locally: 240 -> 182 s for 13.2 M rows); AQE still coalesces the small entities below 64 MB per partition
    "spark.sql.shuffle.partitions": "192",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    **DELTA_OPTIMIZED_WRITES,                     # ~256 MiB files instead of 96 small ones (no OPTIMIZE needed)
}


def _now() -> datetime:
    return datetime.now(UTC)


def key_churn(m: dict[str, int]) -> float:
    """Share of last month's current keys that are absent this month. The change rate does not see a key that changes
    format (an absent key plus a new one, not a changed key): this does."""
    previous = m["unchanged_keys"] + m["changed_keys"] + m["absent_keys"]
    return m["absent_keys"] / max(previous, 1)


def _watermark(ctrl, layer: str, ref: RefMonth, status: str, task: TaskRun, rows: int | None = None) -> None:
    ctrl.set_watermark({"pipeline": PIPELINE, "layer": layer, "ref_month": ref.yyyymm, "status": status,
                        "rows": rows, "run_id": task.ctx.run_id,
                        "applied_at": _now() if status == "DONE" else None, "updated_at": _now()})


def stage_dir(entity: str, ref: RefMonth) -> Path:
    """Local folder for one entity-month's staged data (SSD scratch); removed when the task ends."""
    return get_settings().scratch_dir / "rfb-stage" / f"{entity}-{ref.yyyymm}"


def stage_entity(task: TaskRun, spark, ctrl: DeltaCtrl, ref: RefMonth, entity: str, allow_gap: bool,
                 stage: Path) -> dict:
    """Spark application 1: preconditions, then bronze -> typed -> dedup, written to a local Delta table.

    The dedup window shuffle (24 GiB for estabelecimentos) dies with this application, before the MERGE starts."""
    from pyspark.sql import functions as F

    model = MODELS[entity]
    layer = f"silver.{entity}"
    # ---------------------------------------------------------------- preconditions (BLOCK)
    bronze_wm = ctrl.get_watermark(PIPELINE, f"bronze.{entity}", ref.yyyymm) or {}
    task.check("silver.bronze_month_present", bronze_wm.get("status") == "DONE", entity=entity,
               message=f"{entity}: bronze watermark {ref} = {bronze_wm.get('status', 'absent')}")
    bronze_rows = int(bronze_wm.get("rows") or 0)
    decision = decide_order(ctrl.last_applied(PIPELINE, layer), ref, allow_gap, start=start_month())
    task.check("silver.month_order", not decision.startswith("block"), entity=entity,
               message=f"{entity}: {decision}")

    # ---------------------------------------------------------------- bronze -> typed -> dedup -> stage
    bronze = bronze_partition(spark, entity, ref)
    typed = transform(entity, bronze)
    if model.date_cols:
        bad = bronze.agg(*[F.sum(invalid_date(c)).alias(c) for c in model.date_cols]).first().asDict()
        total_bad = sum(int(v or 0) for v in bad.values())
        task.check("silver.invalid_dates", total_bad <= INVALID_DATE_RATE_MAX * max(bronze_rows, 1),
                   observed=total_bad, threshold=round(INVALID_DATE_RATE_MAX * bronze_rows), entity=entity,
                   per_column={k: int(v or 0) for k, v in bad.items()},
                   message=f"{entity}: unparseable non-zero dates (set to NULL)")
    t = time.monotonic()
    _, _, ranked = dedup(typed, model)
    # local Delta, no optimized-write shuffle: read by application 2, then deleted
    ranked.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .option("optimizeWrite", "false").save((stage / "ranked").as_uri())
    log_event(task.log, "silver_staged", f"{entity}: deduplicated rows staged in {time.monotonic() - t:.0f}s",
              entity=entity, seconds=round(time.monotonic() - t, 1), stage=str(stage))
    return {"bronze_rows": bronze_rows, "decision": decision}


def merge_entity(task: TaskRun, spark, ctrl: DeltaCtrl, quarantine: Quarantine, ref: RefMonth, entity: str,
                 stage: Path, staged: dict) -> dict:
    """Spark application 2: checks over the staged rows, quarantine, then the month as SCD2 (Delta MERGE)."""
    from pyspark.sql import functions as F

    log = task.log
    model = MODELS[entity]
    spec = model.spec()
    layer = f"silver.{entity}"
    bronze_rows, decision = staged["bronze_rows"], staged["decision"]

    ranked = spark.read.format("delta").load((stage / "ranked").as_uri())
    typed_cols = [c for c in ranked.columns if c != "_rn"]
    winners = ranked.where("_rn = 1").drop("_rn")
    losers = ranked.where("_rn > 1").drop("_rn")
    counts = ranked.agg(F.count("*").alias("distinct_rows"),
                        F.sum(F.when(F.col("_rn") > 1, 1).otherwise(0)).alias("conflicts")).first()
    distinct_rows, conflicts = int(counts["distinct_rows"]), int(counts["conflicts"] or 0)
    exact_dups = bronze_rows - distinct_rows
    task.check("silver.duplicates_removed", exact_dups == 0, observed=exact_dups, threshold=0, entity=entity,
               message=f"{entity}: exact duplicate rows dropped")
    task.check("silver.conflicting_duplicates", conflicts == 0, observed=conflicts, threshold=0, entity=entity,
               message=f"{entity}: same key with different values (winner kept, others quarantined)")
    # always replace: a re-run with zero conflicts must also clear the rows of the previous run
    q = None
    if conflicts:
        q = losers.select(F.lit(f"{entity}").alias("source_file"), F.lit("silver").alias("stage"),
                          F.lit("conflicting_duplicate").alias("reason"), F.lit(None).cast("bigint").alias("line_no"),
                          F.to_json(F.struct(*typed_cols)).alias("raw_record"))
    quarantined = quarantine.replace(pipeline=PIPELINE, ref_month=ref.yyyymm, entity=f"silver.{entity}", df=q,
                                     rows=None, run_id=task.ctx.run_id, task_id=task.task_id)
    source = winners
    if entity == "estabelecimentos":
        dv_bad = source.where(~F.col("cnpj_dv_valido")).count()
        task.check("silver.cnpj_dv_valid", dv_bad <= DV_INVALID_RATE_MAX * max(bronze_rows, 1), observed=dv_bad,
                   threshold=round(DV_INVALID_RATE_MAX * bronze_rows), entity=entity,
                   message=f"{entity}: CNPJs whose check digits do not verify")
    source_rows = distinct_rows - conflicts
    keys = source.select(*model.key_cols).distinct().count()
    task.check("silver.natural_key_unique", keys == source_rows, observed=source_rows - keys, threshold=0,
               entity=entity, message=f"{entity}: rows {source_rows:,} vs distinct keys {keys:,} after dedup")

    # ---------------------------------------------------------------- SCD2
    scd2.ensure_table(spark, spec, source.schema)
    state = scd2.month_state(spark, spec, ref)
    first_load = state["min_from"] is None or state["min_from"] == ref.yyyymm
    # RUNNING before the rollback: the watermark must not say DONE while the month is being undone
    _watermark(ctrl, layer, ref, "RUNNING", task)
    try:
        rb = scd2.prepare_month(spark, spec, ref, reapply=decision == "reapply", state=state)
        if rb:
            log_event(log, "scd2_rollback", f"{entity}: re-applying {ref}: removed {rb['deleted_versions']:,} "
                      f"versions, re-opened {rb['reopened_versions']:,}", entity=entity,
                      pending_month=state["pending_month"], **rb)
        t_merge = time.monotonic()
        m = scd2.apply_month(spark, spec, source, ref, task.ctx.run_id, stage_dir=stage)
    except Exception:
        _watermark(ctrl, layer, ref, "FAILED", task)
        raise
    merge_s = time.monotonic() - t_merge
    log_event(log, "scd2_merged", f"{entity}: {m['new_keys']:,} new, {m['changed_keys']:,} changed, "
              f"{m['absent_keys']:,} absent, {m['type1_updates']:,} type-1, {m['unchanged_keys']:,} unchanged "
              f"in {merge_s:.0f}s", entity=entity, seconds=round(merge_s, 1), first_load=first_load, **m)

    current = spark.table(spec.table).where("is_current").count()
    task.check("silver.current_rows_match_source", current == source_rows, observed=current, threshold=source_rows,
               entity=entity, message=f"{entity}: current versions vs source rows after dedup")
    if not first_load:
        rate = m["changed_keys"] / max(source_rows, 1)
        task.check("silver.change_rate", rate <= CHANGE_RATE_MAX, observed=round(rate, 5),
                   threshold=CHANGE_RATE_MAX, entity=entity, message=f"{entity}: share of keys that changed")
        churn = key_churn(m)
        task.check("silver.key_churn", churn <= KEY_CHURN_MAX, observed=round(churn, 5), threshold=KEY_CHURN_MAX,
                   entity=entity, message=f"{entity}: share of last month's keys absent this month")

    _watermark(ctrl, layer, ref, "DONE", task, rows=current)
    stats = record_table_stats(task, spark, spec.table, "silver", ref_month=ref.yyyymm)
    task.add(rows_in=bronze_rows, rows_out=m["rows_inserted"] + m["rows_updated"], rows_rejected=quarantined)
    log_event(log, "silver_done", f"{entity}: {current:,} current keys, {stats.get('rows_total', 0) or 0:,} versions "
              f"in history", entity=entity, current_rows=current, history_rows=stats.get("rows_total"),
              exact_duplicates=exact_dups, conflicts=conflicts)
    return {**m, "current_rows": current, "exact_duplicates": exact_dups, "conflicts": conflicts}


def load_domains(task: TaskRun, spark, ctrl: DeltaCtrl, ref: RefMonth) -> dict:
    """Small code lists: SCD1 snapshot (the list as published in month M), overwritten each run."""
    s = get_settings()
    out = {}
    for entity, table in DOMAIN_TABLES.items():
        layer = f"silver.{entity}"
        wm = ctrl.get_watermark(PIPELINE, f"bronze.{entity}", ref.yyyymm) or {}
        task.check("silver.bronze_month_present", wm.get("status") == "DONE", entity=entity,
                   message=f"{entity}: bronze watermark {ref} = {wm.get('status', 'absent')}")
        df = transform_domain(bronze_partition(spark, entity, ref))
        rows = df.count()
        keys = df.select("codigo").distinct().count()
        task.check("silver.natural_key_unique", rows == keys, observed=rows - keys, threshold=0, entity=entity,
                   message=f"{entity}: codes must be unique")
        name = f"{SILVER_DB}.{table}"
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {name} (codigo string, descricao string, _ref_month int)
                      USING DELTA LOCATION '{s.lake_uri(s.bucket_silver, 'rfb', table)}'
                      COMMENT 'RFB domain {entity}: current list (SCD1)'""")
        df.write.format("delta").mode("overwrite").saveAsTable(name)
        _watermark(ctrl, layer, ref, "DONE", task, rows=rows)
        record_table_stats(task, spark, name, "silver", ref_month=ref.yyyymm)
        task.add(rows_in=rows, rows_out=rows)
        out[entity] = rows
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--ref-month", required=True, help="YYYY-MM or YYYYMM")
    parser.add_argument("--entity", required=True, help="estabelecimentos|empresas|socios|simples|domains")
    parser.add_argument("--allow-gap", action="store_true", help="accept a month gap (source skipped a month)")
    parser.add_argument("--master", default=None, help="Spark master (default: the cluster in spark-defaults)")
    args = parser.parse_args(argv)
    try:
        ref = RefMonth.parse(args.ref_month)
        if args.entity not in (*MODELS, "domains"):
            raise KeyError(f"silver entity must be one of {', '.join((*MODELS, 'domains'))}")
        entities = expand_entities(args.entity)
    except (ValueError, KeyError) as exc:
        parser.error(str(exc))

    def body(task: TaskRun) -> None:
        s = get_settings()

        def session(suffix: str):
            return spark_session(f"rfb04_silver-{args.entity}{suffix}", master=args.master, conf=SPARK_CONF)

        def setup(spark) -> DeltaCtrl:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB} COMMENT 'RFB typed, deduplicated, SCD2 history' "
                      f"LOCATION '{s.lake_uri(s.bucket_silver, 'rfb')}/'")
            return DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure()

        if args.entity == "domains":
            with session("") as spark:
                task.metric(domains=load_domains(task, spark, setup(spark), ref))
            return
        results = {}
        for entity in entities:
            # two Spark applications per entity: each one's scratch (shuffle, spill) is deleted when it stops
            t0, stage = time.monotonic(), stage_dir(entity, ref)
            shutil.rmtree(stage, ignore_errors=True)
            try:
                with session("-dedup") as spark:
                    staged = stage_entity(task, spark, setup(spark), ref, entity, args.allow_gap, stage)
                with session("-merge") as spark:
                    quarantine = Quarantine(spark, bucket=s.bucket_audit).ensure()
                    results[entity] = merge_entity(task, spark, setup(spark), quarantine, ref, entity, stage,
                                                   staged)
            finally:
                shutil.rmtree(stage, ignore_errors=True)
            results[entity]["seconds"] = round(time.monotonic() - t0, 1)
        task.metric(entities=results)

    return run_task(body, pipeline=PIPELINE, task_id=f"rfb04_silver.{args.entity}", layer="silver", ref_month=ref,
                    entity=args.entity, params={"entity": args.entity, "allow_gap": args.allow_gap})


if __name__ == "__main__":
    sys.exit(main())
