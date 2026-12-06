"""nfe03 - Delta bronze -> silver `nfe_silver.{nota, item, evento}` + quarantine, per delivery batch (ADR 0012 §2).

    python -m pipelines.nfe.nfe03_silver
    python -m pipelines.nfe.nfe03_silver --master local[4]

For every batch in BRONZE (ctrl.delivery_batch), its rows of `nfe_bronze.xml_raw` are parsed once with `from_xml`
(schema derived from the contract in silver_model.py) and every file ends in exactly one outcome, recorded in
`nfe_silver.arquivo` (one row per bronze file, the lineage the reconcile and the truth gate read):

    nota        an authorized note, first arrival of its key      -> nota (+ its items in item)
    evento      a registered event of a note already in silver    -> evento
    quarantine  an entry rule failed (reason)                      -> audit.quarantine (batch_id scope)
    resend      identical bytes of a document already kept         -> nothing (resend_of_batch says where it is)

Entry rules (first failure wins): file not UTF-8 / unknown root; notes: XML malformed, no authorization protocol,
invalid key/DV, protocol key differs, cStat != 100, invalid issuer CNPJ, unreadable dhEmi; events: malformed, invalid
key, not registered (cStat not 135/136/155), unreadable dhEvento, note not in silver. Then identity:
    same key, same sha256 as the kept one        -> resend (WARN when the kept one came in another batch); inside
                                                    one batch the shortest file name is kept, then alphabetical
    same key, other sha256 than the kept one     -> quarantine chave_conflitante / evento_conflitante (the kept stays)
    same key, several sha256 inside this batch   -> all of them quarantined (nothing says which is authentic)
Fiscal inconsistencies (totals, codes, rates) are NOT entry rules: they are findings (milestone 3).

Idempotent: a rerun of a batch replaces its rows (`replaceWhere _batch_id = B` on each table, its quarantine rows by
batch_id) and compares against the rows of the OTHER batches only. Notes are never updated by another batch.
Checks after the write, read back from the tables (BLOCK): the rows of each table = the outcomes of the batch, and no
natural key twice (`nota` key, `item` key + nItem, `evento` key + type + sequence). WARN: quarantine, resends across
batches, values that did not fit their type.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, datetime
from typing import Any

from pipelines.commons.ctrl import CtrlStore, DeltaCtrl
from pipelines.commons.delta_stats import record_table_stats
from pipelines.commons.logger import log_event
from pipelines.commons.quarantine import Quarantine
from pipelines.commons.settings import get_settings
from pipelines.commons.spark import DELTA_OPTIMIZED_WRITES, spark_session
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import BRONZE_TABLE, PIPELINE, valid_batch_id

TASK_ID = "nfe03_silver"
SPARK_CONF = {
    "spark.sql.parquet.compression.codec": "zstd",
    "spark.sql.shuffle.partitions": "8",
    **DELTA_OPTIMIZED_WRITES,
}
RAW_SAMPLE_CHARS = 2000          # quarantine keeps the head of the text; the whole file stays in bronze and custody
QUARANTINE_ENTITY = {"nfe": "nota", "evento": "evento", "unknown": "file"}

TABLES = {   # table -> (partition column, comment)
    M.NOTA_TABLE: ("_issue_month", "NF-e notes (one row per access key, first arrival), typed from the XML"),
    M.ITEM_TABLE: ("_issue_month", "NF-e items (key + nItem) with the IBS/CBS groups as typed columns"),
    M.EVENTO_TABLE: ("_event_month", "NF-e events (key + tpEvento + nSeqEvento): cancellation and others"),
    M.ARQUIVO_TABLE: ("_claim_month", "outcome of every bronze file: nota | evento | quarantine | resend"),
}


# ------------------------------------------------------------------------------------------------- tables
def ensure_database(spark) -> None:
    s = get_settings()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {M.SILVER_DATABASE} COMMENT 'NF-e silver: notes, items, events' "
              f"LOCATION '{s.lake_uri(s.bucket_silver, 'nfe')}/'")


def ensure_table(spark, table: str, schema) -> None:
    """Created from the schema the code produces (the contract), with the ADR 0012 partition and location."""
    if spark.catalog.tableExists(table):
        return
    s = get_settings()
    partition, comment = TABLES[table]
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema.fields)
    location = s.lake_uri(s.bucket_silver, "nfe", table.split(".", 1)[1])
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({cols}) USING DELTA PARTITIONED BY ({partition}) "
              f"LOCATION '{location}' COMMENT '{comment}'")


def ensure_status_view(spark) -> None:
    spark.sql(f"""CREATE OR REPLACE VIEW {M.NOTA_STATUS_VIEW}
        COMMENT 'status of every note: cancelada when a registered cancellation (110111) exists, else autorizada'
        AS SELECT n.chave_acesso, n._issue_month,
                  CASE WHEN c.chave_acesso IS NULL THEN 'autorizada' ELSE 'cancelada' END AS status,
                  c.dh_cancelamento
           FROM {M.NOTA_TABLE} n
           LEFT JOIN (SELECT chave_acesso, min(dh_evento) AS dh_cancelamento FROM {M.EVENTO_TABLE}
                      WHERE tp_evento = '{M.CANCEL_EVENT}' GROUP BY chave_acesso) c
             ON c.chave_acesso = n.chave_acesso""")


def write_batch(spark, table: str, df, predicate: str) -> None:
    ensure_table(spark, table, df.schema)
    # mergeSchema: the contract grows by adding columns (milestone 3: v_ii and the base terms); rows of batches loaded
    # before keep NULL in them until their batch is reloaded
    (df.write.format("delta").mode("overwrite").option("replaceWhere", predicate).option("mergeSchema", "true")
       .saveAsTable(table))


# ------------------------------------------------------------------------------------------------- classification
def classify_notes(df):
    """bronze rows of doc_type nfe -> + p (parsed), chave_acesso, reason (NULL = passes the entry rules)."""
    from pyspark.sql import functions as F

    p = df.withColumn("p", F.from_xml("xml", M.note_parse_schema(), M.XML_OPTIONS))
    at = lambda path: M.path_col("p", path)  # noqa: E731
    id_ = at(f"{M.PREFIX}._Id")
    chave = F.substring(id_, 4, 44)
    cnpj, cpf = at(f"{M.PREFIX}.emit.CNPJ"), at(f"{M.PREFIX}.emit.CPF")
    issuer_ok = (F.when(cnpj.isNotNull(), M.cnpj_ok(cnpj))
                 .when(cpf.isNotNull(), F.coalesce(cpf.rlike(r"^[0-9]{11}$"), F.lit(False)))
                 .otherwise(F.lit(False)))
    reason = (
        F.when(F.col("p._corrupt_record").isNotNull(), "xml_corrompido")
        .when(F.substring("xml", 1, 512).rlike(M.BARE_NFE_ROOT), "sem_protocolo")
        .when(at(M.PREFIX).isNull(), "xml_corrompido")
        .when(F.col("p.protNFe").isNull(), "sem_protocolo")
        .when(~(F.coalesce(id_.startswith("NFe"), F.lit(False)) & (F.length(id_) == 47) & M.key_ok(chave)),
              "chave_invalida")
        .when(~F.coalesce(chave == at("protNFe.infProt.chNFe"), F.lit(False)), "chave_divergente_protocolo")
        .when(F.coalesce(at("protNFe.infProt.cStat"), F.lit("")) != "100", "nao_autorizada")
        .when(~issuer_ok, "cnpj_emitente_invalido")
        .when(M.typed(at(f"{M.PREFIX}.ide.dhEmi"), "ts").isNull(), "dh_emi_invalido")
    )
    return p.withColumn("chave_acesso", chave).withColumn("reason", reason)


def classify_events(df):
    from pyspark.sql import functions as F

    e = df.withColumn("e", F.from_xml("xml", M.event_parse_schema(), M.XML_OPTIONS))
    at = lambda path: M.path_col("e", path)  # noqa: E731
    chave = at(f"{M.E}.chNFe")
    reason = (
        F.when(F.col("e._corrupt_record").isNotNull() | F.col("e.evento").isNull(), "xml_corrompido")
        .when(~M.key_ok(chave), "chave_invalida")
        .when(~F.coalesce(at("retEvento.infEvento.cStat").isin(*M.EVENT_REGISTERED), F.lit(False)),
              "evento_nao_registrado")
        .when(M.typed(at(f"{M.E}.dhEvento"), "ts").isNull(), "dh_evento_invalido")
    )
    return (e.withColumn("chave_acesso", chave)
             .withColumn("tp_evento_raw", at(f"{M.E}.tpEvento"))
             .withColumn("n_seq_raw", at(f"{M.E}.nSeqEvento"))
             .withColumn("reason", reason))


def resolve_identity(valid, keys: list[str], existing, bid: str, conflict_reason: str):
    """valid rows (keys, file_name, _file_sha256) -> + decision keep | resend | conflict, resend_of_batch.
    `existing` = (keys, ex_sha, ex_batch) of the rows kept by OTHER batches (unique per key, checked BLOCK)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy(*keys)
    v = (valid.withColumn("n_sha", F.size(F.collect_set("_file_sha256").over(w)))
              # identical copies inside the batch: keep the shortest name (a source renames a resend by adding a
              # suffix: `-reenvio1`), then the first alphabetically, so the lineage points at the original file
              .withColumn("rn", F.row_number().over(w.orderBy(F.length("file_name"), "file_name")))
              .join(existing, keys, "left"))
    decision = (F.when(F.col("ex_sha").isNotNull() & (F.col("_file_sha256") == F.col("ex_sha")), "resend")
                .when(F.col("ex_sha").isNotNull(), "conflict")
                .when(F.col("n_sha") > 1, "conflict")
                .when(F.col("rn") == 1, "keep")
                .otherwise("resend"))
    return (v.withColumn("decision", decision)
             .withColumn("resend_of_batch", F.when(F.col("decision") != "resend", None)
                         .when(F.col("ex_sha").isNotNull(), F.col("ex_batch")).otherwise(F.lit(bid)))
             .withColumn("reason", F.when(F.col("decision") == "conflict", F.lit(conflict_reason))
                         .otherwise(F.col("reason")))
             .drop("n_sha", "rn", "ex_sha", "ex_batch"))


def existing_rows(spark, table: str, keys: list[str], bid: str):
    """Keys kept by the other batches (empty frame before the first load)."""
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(table):
        schema = ", ".join(f"{k} string" for k in keys) + ", ex_sha string, ex_batch string"
        return spark.createDataFrame([], schema)
    return (spark.table(table).where(F.col("_batch_id") != bid)
            .select(*[F.col(k).cast("string").alias(k) for k in keys],
                    F.col("_file_sha256").alias("ex_sha"), F.col("_batch_id").alias("ex_batch")))


# ------------------------------------------------------------------------------------------------- per batch
def load_batch(task: TaskRun, spark, ctrl: CtrlStore, quarantine: Quarantine, batch: dict[str, Any]) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    bid, month = batch["batch_id"], int(batch["claim_month"])
    if not valid_batch_id(bid):                       # never interpolate anything else into a predicate
        raise ValueError(f"unsafe batch_id {bid!r}")
    run_id, loaded = task.ctx.run_id, datetime.now(UTC)
    t0 = time.monotonic()
    bronze = (spark.table(BRONZE_TABLE).where((F.col("_claim_month") == month) & (F.col("_batch_id") == bid))
              .select("file_name", "_file_sha256", "doc_type", "xml", "decode_error"))
    lineage = [F.lit(bid).alias("_batch_id"), "file_name", "_file_sha256", F.lit(run_id).alias("_run_id"),
               F.lit(loaded).cast("timestamp").alias("_loaded_at")]

    # 1. entry rules
    notes = classify_notes(bronze.where("doc_type = 'nfe'")).persist(StorageLevel.MEMORY_AND_DISK)
    events = classify_events(bronze.where("doc_type = 'evento'")).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # 2. identity of the notes that passed
        nk = resolve_identity(notes.where("reason IS NULL").select("chave_acesso", "file_name", "_file_sha256",
                                                                    "reason"),
                              ["chave_acesso"], existing_rows(spark, M.NOTA_TABLE, ["chave_acesso"], bid), bid,
                              "chave_conflitante")
        note_outcome = (notes.join(nk.select("file_name", "decision", "resend_of_batch",
                                             F.col("reason").alias("id_reason")), "file_name", "left")
                        .withColumn("reason", F.coalesce("reason", "id_reason")))
        kept_keys = note_outcome.where("decision = 'keep'").select("chave_acesso")

        # 3. events: link to a note (kept by any batch), then identity
        known = (spark.table(M.NOTA_TABLE).where(F.col("_batch_id") != bid).select("chave_acesso")
                 if spark.catalog.tableExists(M.NOTA_TABLE) else spark.createDataFrame([], "chave_acesso string"))
        known = known.unionByName(kept_keys).distinct().withColumn("_known", F.lit(True))
        ev = (events.join(known, "chave_acesso", "left")
                    .withColumn("reason", F.when(F.col("reason").isNull() & F.col("_known").isNull(),
                                                 F.lit("evento_sem_nota")).otherwise(F.col("reason")))
                    .drop("_known"))
        ev_keys = ["chave_acesso", "tp_evento_raw", "n_seq_raw"]
        existing_ev = existing_rows(spark, M.EVENTO_TABLE, ["chave_acesso", "tp_evento", "n_seq_evento"], bid)
        existing_ev = (existing_ev.withColumnRenamed("tp_evento", "tp_evento_raw")
                       .withColumnRenamed("n_seq_evento", "n_seq_raw"))
        ek = resolve_identity(ev.where("reason IS NULL").select(*ev_keys, "file_name", "_file_sha256", "reason"),
                              ev_keys, existing_ev, bid, "evento_conflitante")
        event_outcome = (ev.join(ek.select("file_name", "decision", "resend_of_batch",
                                           F.col("reason").alias("id_reason")), "file_name", "left")
                         .withColumn("reason", F.coalesce("reason", "id_reason")))

        # 4. silver rows
        kept_notes = note_outcome.where("decision = 'keep'")
        nota = kept_notes.select(
            "chave_acesso", *M.typed_columns("p", M.NOTA_COLUMNS),
            F.size(M.path_col("p", f"{M.PREFIX}.det")).alias("qtd_itens"), *lineage,
            M.month_of(M.path_col("p", f"{M.PREFIX}.ide.dhEmi")).alias("_issue_month"))
        item = (nota.select("chave_acesso", *M.ITEM_NOTE_COLUMNS, "_batch_id", "file_name", "_file_sha256",
                            "_run_id", "_loaded_at", "_issue_month")
                .join(kept_notes.select("chave_acesso", F.explode(M.path_col("p", f"{M.PREFIX}.det")).alias("d")),
                      "chave_acesso")
                .select("chave_acesso", *M.typed_columns("d", M.ITEM_COLUMNS), *M.ITEM_NOTE_COLUMNS,
                        "_batch_id", "file_name", "_file_sha256", "_run_id", "_loaded_at", "_issue_month"))
        kept_events = event_outcome.where("decision = 'keep'")
        evento = kept_events.select(
            "chave_acesso", *M.typed_columns("e", M.EVENTO_COLUMNS), *lineage,
            M.month_of(M.path_col("e", f"{M.E}.dhEvento")).alias("_event_month"))

        def outcome(df, kind: str):
            return df.select(
                F.lit(bid).alias("_batch_id"), "file_name", "_file_sha256", "doc_type", "chave_acesso",
                F.when(F.col("reason").isNotNull(), "quarantine").when(F.col("decision") == "resend", "resend")
                 .otherwise(F.lit(kind)).alias("outcome"),
                "reason", "resend_of_batch", F.lit(run_id).alias("_run_id"),
                F.lit(loaded).cast("timestamp").alias("_loaded_at"), F.lit(month).alias("_claim_month"))

        unknown = bronze.where("doc_type NOT IN ('nfe', 'evento')").select(
            "file_name", "_file_sha256", "doc_type", F.lit(None).cast("string").alias("chave_acesso"),
            F.when(F.col("decode_error"), "nao_utf8").otherwise("raiz_desconhecida").alias("reason"),
            F.lit(None).cast("string").alias("decision"), F.lit(None).cast("string").alias("resend_of_batch"))
        arquivo = (outcome(note_outcome, "nota").unionByName(outcome(event_outcome, "evento"))
                   .unionByName(outcome(unknown, "unknown")))
        type_errors = {**M.type_error_counts(kept_notes, "p", M.NOTA_COLUMNS),
                       **{f"item.{k}": v for k, v in M.type_error_counts(
                           kept_notes.select(F.explode(M.path_col("p", f"{M.PREFIX}.det")).alias("d")),
                           "d", M.ITEM_COLUMNS).items()},
                       **{f"evento.{k}": v for k, v in M.type_error_counts(kept_events, "e", M.EVENTO_COLUMNS)
                          .items()}}

        # 5. write (each table: this batch's rows replaced in one commit)
        pred = f"_batch_id = '{bid}'"
        write_batch(spark, M.NOTA_TABLE, nota, pred)
        write_batch(spark, M.ITEM_TABLE, item, pred)
        write_batch(spark, M.EVENTO_TABLE, evento, pred)
        write_batch(spark, M.ARQUIVO_TABLE, arquivo, f"_claim_month = {month} AND {pred}")
        ensure_status_view(spark)
        raw = bronze.select("file_name", "xml")
        q_rows = (spark.table(M.ARQUIVO_TABLE).where((F.col("_claim_month") == month) & (F.col("_batch_id") == bid)
                                                      & (F.col("outcome") == "quarantine"))
                  .join(raw, "file_name", "left"))
        stage = F.lit("validate")
        for reason, st in M.REASON_STAGE.items():
            stage = F.when(F.col("reason") == reason, F.lit(st)).otherwise(stage)
        quarantined = 0
        for doc_type, entity in QUARANTINE_ENTITY.items():
            sel = (q_rows.where(F.col("doc_type") == doc_type if doc_type != "unknown"
                                else ~F.col("doc_type").isin("nfe", "evento"))
                   .select(F.col("file_name").alias("source_file"), stage.alias("stage"), "reason",
                           F.lit(None).cast("bigint").alias("line_no"),
                           F.substring("xml", 1, RAW_SAMPLE_CHARS).alias("raw_record")))
            quarantined += quarantine.replace(pipeline=PIPELINE, ref_month=month, entity=entity, df=sel,
                                              run_id=run_id, task_id=TASK_ID, batch_id=bid)
    finally:
        notes.unpersist()
        events.unpersist()
    write_s = time.monotonic() - t0

    # 6. read back
    return check_batch(task, spark, ctrl, batch, quarantined=quarantined, type_errors=type_errors, seconds=write_s)


def check_batch(task: TaskRun, spark, ctrl: CtrlStore, batch: dict[str, Any], *, quarantined: int,
                type_errors: dict[str, int], seconds: float) -> dict[str, Any]:
    from pyspark.sql import functions as F

    bid, month = batch["batch_id"], int(batch["claim_month"])
    mine = F.col("_batch_id") == bid
    outcomes = {r["outcome"]: int(r["count"]) for r in spark.table(M.ARQUIVO_TABLE)
                .where((F.col("_claim_month") == month) & mine).groupBy("outcome").count().collect()}
    reasons = {r["reason"]: int(r["count"]) for r in spark.table(M.ARQUIVO_TABLE)
               .where((F.col("_claim_month") == month) & mine & (F.col("outcome") == "quarantine"))
               .groupBy("reason").count().collect()}
    cross = (spark.table(M.ARQUIVO_TABLE).where((F.col("_claim_month") == month) & mine
                                                & (F.col("outcome") == "resend") & (F.col("resend_of_batch") != bid))
             .count())
    bronze_rows = spark.table(BRONZE_TABLE).where((F.col("_claim_month") == month) & mine).count()
    nota = spark.table(M.NOTA_TABLE).where(mine)
    notes, items_declared = (lambda r: (int(r[0]), int(r[1] or 0)))(nota.agg(F.count("*"), F.sum("qtd_itens")).first())
    items = spark.table(M.ITEM_TABLE).where(mine).count()
    events = spark.table(M.EVENTO_TABLE).where(mine).count()
    observed = {"bronze": bronze_rows, "files": sum(outcomes.values()), "nota": notes, "evento": events,
                "items": items, "items_declared": items_declared, "quarantine": quarantined, **{
                    f"outcome_{k}": v for k, v in outcomes.items()}}
    ok_rows = (sum(outcomes.values()) == bronze_rows and outcomes.get("nota", 0) == notes
               and outcomes.get("evento", 0) == events and outcomes.get("quarantine", 0) == quarantined
               and items == items_declared)
    task.check("nfe.silver_rows_match_outcome", ok_rows, observed=sum(outcomes.values()), threshold=bronze_rows,
               message=f"{bid}: every bronze file has one outcome and each table holds exactly its outcome rows",
               batch_id=bid, counts=observed)

    dup = {}
    keys = nota.select("chave_acesso")
    for table, cols in ((M.NOTA_TABLE, ["chave_acesso"]), (M.ITEM_TABLE, ["chave_acesso", "n_item"]),
                        (M.EVENTO_TABLE, ["chave_acesso", "tp_evento", "n_seq_evento"])):
        scope = spark.table(table).join(keys.unionByName(spark.table(M.EVENTO_TABLE).where(mine)
                                                         .select("chave_acesso")).distinct(), "chave_acesso",
                                        "left_semi")
        n = scope.groupBy(*cols).count().where("count > 1").count()
        if n:
            dup[table] = n
    task.check("nfe.silver_key_unique", not dup, observed=sum(dup.values()), threshold=0,
               message=f"{bid}: natural keys present more than once in silver", batch_id=bid, tables=dup)
    task.check("nfe.silver_quarantine", quarantined == 0, observed=quarantined, threshold=0,
               message=f"{bid}: files quarantined by the entry rules", batch_id=bid, reasons=reasons)
    task.check("nfe.silver_cross_batch_resend", cross == 0, observed=cross, threshold=0,
               message=f"{bid}: documents already kept from another delivery batch arrived again", batch_id=bid)
    task.check("nfe.silver_type_errors", not type_errors, observed=sum(type_errors.values()), threshold=0,
               message=f"{bid}: values present in the XML that did not fit their silver type (kept as NULL)",
               batch_id=bid, columns=type_errors)

    ctrl.upsert_batch({**batch, "status": "SILVER", "last_run_id": task.ctx.run_id, "updated_at": datetime.now(UTC)})
    log_event(task.log, "batch_silver",
              f"{bid}: {notes} notes, {items} items, {events} events, {quarantined} quarantined, "
              f"{outcomes.get('resend', 0)} resends ({cross} from other batches) in {seconds:.1f}s",
              batch_id=bid, rows_bronze=bronze_rows, notes=notes, items=items, events=events,
              quarantined=quarantined, resends=outcomes.get("resend", 0), resends_cross_batch=cross, reasons=reasons,
              seconds=round(seconds, 3))
    return {"notes": notes, "items": items, "events": events, "quarantined": quarantined,
            "resends": outcomes.get("resend", 0), "files": sum(outcomes.values()), "reasons": reasons}


def run_silver(task: TaskRun, spark, ctrl: CtrlStore, quarantine: Quarantine) -> dict[str, Any]:
    batches = ctrl.batches(PIPELINE, {"BRONZE"})
    if not batches:
        raise TaskSkipped("no batch waiting for silver")
    ensure_database(spark)
    totals = {"notes": 0, "items": 0, "events": 0, "quarantined": 0, "resends": 0, "files": 0}
    reasons: dict[str, int] = {}
    for b in sorted(batches, key=lambda x: (x["claim_month"], x["claimed_at"] or datetime.min.replace(tzinfo=UTC),
                                            x["batch_id"])):
        r = load_batch(task, spark, ctrl, quarantine, b)          # oldest delivery first: first arrival wins
        for k in totals:
            totals[k] += r[k]
        for k, v in r["reasons"].items():
            reasons[k] = reasons.get(k, 0) + v
    task.set(rows_in=totals["files"], rows_out=totals["notes"] + totals["events"],
             rows_rejected=totals["quarantined"], files_total=totals["files"])
    task.metric(batches=len(batches), items=totals["items"], resends=totals["resends"], quarantine_reasons=reasons)
    for table in (M.NOTA_TABLE, M.ITEM_TABLE, M.EVENTO_TABLE, M.ARQUIVO_TABLE):
        record_table_stats(task, spark, table, "silver", count_rows=True)
    return {**totals, "batches": len(batches), "reasons": reasons}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        s = get_settings()
        with spark_session(TASK_ID, master=args.master, conf=SPARK_CONF) as spark:
            run_silver(task, spark, DeltaCtrl(spark, bucket=s.bucket_ctrl).ensure(),
                       Quarantine(spark, bucket=s.bucket_audit).ensure())

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="silver", params={"master": args.master})


if __name__ == "__main__":
    sys.exit(main())
