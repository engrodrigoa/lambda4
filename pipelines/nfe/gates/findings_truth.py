"""Gate: current fiscal findings x the ground truth of their delivery batches (milestone 3c, ADR 0013 §6), and the
promotion of the rule set that produced them.

    python -m pipelines.nfe.gates.findings_truth
    python -m pipelines.nfe.gates.findings_truth --batch-id lote_x__0123456789ab --no-promote

Only gates read the ground truth (`<LANDING_URI>/nfe/truth/<batch_id>.csv`) and `nfe_eval` (design 0003 §4). For every
batch that has findings' notes in silver and a truth file:

    truth label L on (file, item)  -> the catalog rule whose `anomaly.label` is L must have a current finding on
                                      (note, item); note-level rules (E01, E02) on (note, NULL)
    current finding not planted    -> false positive
    authorizer_gap of a found one  -> must equal the flag derived from the catalog (`nt_refs` same, `since` <= issue
                                      date, model 55): the generator never writes it (ADR 0013 amendment of 3b)

Passes only with, per rule: every planted label found (recall 100 %), no false positive, no gap mismatch; every rule
whose catalog anomaly is `planted` exercised at least once (a rule never tested is not promoted); every current
finding from the repository's rule set version. Result per rule -> `nfe_eval.findings_gate` (one row per rule x
gate run), labels -> `nfe_eval.fiscal_truth`. A pass promotes the rule set (`nfe_ref.rule_set.promoted`); a failure
BLOCKs (`nfe.findings_gate`), so the DAG does not emit `NFE_FINDINGS`.

Truth files of the first generator version (before milestone 3b) have no `item` column: their only item-level label,
`cclasstrib_incoerente`, was always planted on item 1 (`gen_nfe.ITEM_DO_DEFEITO`).
"""
from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from datetime import UTC, datetime
from typing import Any

from pipelines.commons.logger import log_event
from pipelines.commons.settings import get_settings
from pipelines.commons.task import TaskRun, TaskSkipped, run_task
from pipelines.nfe import audit_model as A
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE, NfeLanding, valid_batch_id
from pipelines.nfe.gates.silver_truth import EVAL_DATABASE, ensure_eval

TASK_ID = "gate_findings_truth"
TRUTH_TABLE = f"{EVAL_DATABASE}.fiscal_truth"
GATE_TABLE = f"{EVAL_DATABASE}.findings_gate"
LEGACY_ITEM = {"cclasstrib_incoerente": 1}           # truth files without the `item` column (generator lambda4-2)
TRUTH_DDL = "_batch_id string, file_name string, chave string, anomaly string, n_item int, rule_id string, " \
            "loaded_at timestamp"
GATE_DDL = ("gate_run_id string, rule_id string, rule_set_version string, planted int, found int, missed int, "
            "false_positives int, gap_mismatches int, passed boolean, batches array<string>, checked_at timestamp")


def label_rules(rule_set: dict[str, Any]) -> dict[str, str]:
    """anomaly label -> rule id, for the engine's rules."""
    return {r["anomaly"]["label"]: r["id"] for r in A.engine_rules(rule_set)}


def read_fiscal_truth(nl: NfeLanding, bid: str, labels: dict[str, str]) -> list[dict[str, Any]] | None:
    path = nl.truth / f"{bid}.csv"
    if not path.is_file():
        return None
    out = []
    with path.open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            rule = labels.get(r["anomalia"])
            if rule is None:
                continue                                  # data anomalies, resends, cancellations: other gates
            item = r.get("item")
            n_item = None if rule in A.NOTE_RULES else int(item) if item else LEGACY_ITEM.get(r["anomalia"])
            out.append({"file_name": r["arquivo"], "chave": r["chave"], "anomaly": r["anomalia"], "n_item": n_item,
                        "rule_id": rule})
    return out


def compare(truth: list[dict[str, Any]], findings: list[dict[str, Any]], notes: dict[str, dict[str, Any]],
            rule_set: dict[str, Any]) -> dict[str, Any]:
    """Pure. truth rows (chave, n_item, rule_id); findings rows (chave_acesso, n_item, rule_id, authorizer_gap,
    rule_set_version); notes: chave -> {dt_emissao, modelo} of the labelled notes in silver."""
    rules = {r["id"]: r for r in A.engine_rules(rule_set)}
    version = str(rule_set["catalog"]["rule_set_version"])
    expected = {(t["chave"], t["n_item"], t["rule_id"]) for t in truth}
    actual = {(f["chave_acesso"], f["n_item"], f["rule_id"]): f for f in findings}
    per_rule: dict[str, Counter] = {rid: Counter() for rid in rules}
    misses, false_pos, gap_bad = [], [], []
    for key in sorted(expected, key=str):
        chave, n_item, rid = key
        per_rule[rid]["planted"] += 1
        f = actual.get(key)
        if f is None:
            per_rule[rid]["missed"] += 1
            misses.append({"chave": chave, "n_item": n_item, "rule_id": rid, "in_silver": chave in notes})
            continue
        per_rule[rid]["found"] += 1
        note = notes.get(chave) or {}
        want = A.authorizer_gap(rules[rid], note["dt_emissao"], note.get("modelo")) if note.get("dt_emissao") else None
        if want is None or bool(f["authorizer_gap"]) != want:
            per_rule[rid]["gap_mismatches"] += 1
            gap_bad.append({"chave": chave, "n_item": n_item, "rule_id": rid, "flag": f["authorizer_gap"],
                            "expected": want})
    for key in sorted(actual, key=str):
        if key not in expected:
            per_rule.setdefault(key[2], Counter())["false_positives"] += 1
            false_pos.append({"chave": key[0], "n_item": key[1], "rule_id": key[2]})
    other_versions = sorted({f["rule_set_version"] for f in findings} - {version})
    unexercised = sorted(r["id"] for r in rules.values()
                         if r["anomaly"]["state"] == "planted" and per_rule[r["id"]]["planted"] == 0)
    by_rule = {rid: {"planted": c["planted"], "found": c["found"], "missed": c["missed"],
                     "false_positives": c["false_positives"], "gap_mismatches": c["gap_mismatches"],
                     "passed": c["missed"] == 0 and c["false_positives"] == 0 and c["gap_mismatches"] == 0
                     and rid not in unexercised} for rid, c in per_rule.items()}
    passed = all(v["passed"] for v in by_rule.values()) and not other_versions
    return {"by_rule": by_rule, "misses": misses, "false_positives": false_pos, "gap_mismatches": gap_bad,
            "unexercised": unexercised, "other_versions": other_versions, "passed": passed,
            "planted": sum(v["planted"] for v in by_rule.values()), "found": sum(v["found"] for v in by_rule.values())}


def ensure_tables(spark) -> None:
    s = get_settings()
    ensure_eval(spark)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TRUTH_TABLE} ({TRUTH_DDL}) USING DELTA "
              f"LOCATION '{s.lake_uri(s.bucket_gold, EVAL_DATABASE, 'fiscal_truth')}' "
              f"COMMENT 'fiscal anomaly labels of each delivery batch, mapped to their catalog rule'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {GATE_TABLE} ({GATE_DDL}) USING DELTA "
              f"LOCATION '{s.lake_uri(s.bucket_gold, EVAL_DATABASE, 'findings_gate')}' "
              f"COMMENT 'current findings x ground truth per rule, one row per gate run'")


def promote(spark, version: str, run_id: str, now: datetime) -> bool:
    from delta.tables import DeltaTable

    table = DeltaTable.forName(spark, R.RULE_SET_TABLE)
    pending = spark.table(R.RULE_SET_TABLE).where(f"rule_set_version = '{version}' AND NOT promoted").count()
    if not pending:
        return False
    table.update(condition=f"rule_set_version = '{version}' AND NOT promoted",
                 set={"promoted": "true", "promoted_at": f"timestamp'{now.strftime('%Y-%m-%d %H:%M:%S')}'",
                      "promoted_by_run": f"'{run_id.replace(chr(39), '')}'"})
    return True


def run_gate(task: TaskRun, spark, nl: NfeLanding, batch_ids: list[str] | None = None, *,
             rule_set: dict[str, Any] | None = None, promote_on_pass: bool = True,
             now: datetime | None = None) -> dict[str, Any]:
    from pyspark.sql import functions as F

    now = now or datetime.now(UTC)
    rule_set = rule_set or R.load_rule_set()
    version = str(rule_set["catalog"]["rule_set_version"])
    if not spark.catalog.tableExists(A.FINDING_TABLE):
        raise TaskSkipped("nfe_findings.finding does not exist yet: run nfe06_audit first")
    audited = sorted(r["b"] for r in spark.table(A.AUDIT_BATCH_TABLE)
                     .select(F.explode("batch_ids").alias("b")).distinct().collect()) \
        if spark.catalog.tableExists(A.AUDIT_BATCH_TABLE) else []
    batch_ids = batch_ids or audited
    labels = label_rules(rule_set)
    truth: list[dict[str, Any]] = []
    gated, no_truth = [], []
    for bid in batch_ids:
        if not valid_batch_id(bid):
            raise ValueError(f"unsafe batch_id {bid!r}")
        rows = read_fiscal_truth(nl, bid, labels)
        if rows is None:
            no_truth.append(bid)
            continue
        gated.append(bid)
        truth += [{**r, "_batch_id": bid} for r in rows]
    task.check("nfe.findings_gate_truth_missing", not no_truth, observed=len(no_truth), threshold=0,
               message="audited batches without a ground-truth file are not gated", batches=no_truth)
    if not gated:
        raise TaskSkipped("no audited batch has a ground-truth file")

    ensure_tables(spark)
    for bid in gated:
        (spark.createDataFrame([(bid, t["file_name"], t["chave"], t["anomaly"], t["n_item"], t["rule_id"], now)
                                for t in truth if t["_batch_id"] == bid], TRUTH_DDL)
         .write.format("delta").mode("overwrite").option("replaceWhere", f"_batch_id = '{bid}'")
         .saveAsTable(TRUTH_TABLE))
    nota = spark.table(M.NOTA_TABLE).where(F.col("_batch_id").isin(gated))
    findings = [r.asDict() for r in spark.table(A.CURRENT_VIEW).where(F.col("_batch_id").isin(gated))
                .select("chave_acesso", "n_item", "rule_id", "authorizer_gap", "rule_set_version").collect()]
    labelled = sorted({t["chave"] for t in truth})
    notes = {r["chave_acesso"]: {"dt_emissao": r["dt_emissao"], "modelo": r["modelo"]} for r in
             spark.table(M.NOTA_TABLE).where(F.col("chave_acesso").isin(labelled))
             .select("chave_acesso", "dt_emissao", "modelo").collect()}
    result = compare(truth, findings, notes, rule_set)

    gate_rows = [(task.ctx.run_id, rid, version, v["planted"], v["found"], v["missed"], v["false_positives"],
                  v["gap_mismatches"], v["passed"], gated, now) for rid, v in sorted(result["by_rule"].items())]
    gate_rows.append((task.ctx.run_id, "*", version, result["planted"], result["found"], len(result["misses"]),
                      len(result["false_positives"]), len(result["gap_mismatches"]), result["passed"], gated, now))
    spark.createDataFrame(gate_rows, GATE_DDL).write.format("delta").mode("append").saveAsTable(GATE_TABLE)
    promoted = promote(spark, version, task.ctx.run_id, now) if result["passed"] and promote_on_pass else False

    task.set(rows_in=nota.count(), rows_out=len(findings))
    task.metric(batches=len(gated), planted=result["planted"], found=result["found"],
                missed=len(result["misses"]), false_positives=len(result["false_positives"]),
                gap_mismatches=len(result["gap_mismatches"]), unexercised=result["unexercised"],
                recall_by_rule={rid: (round(v["found"] / v["planted"], 4) if v["planted"] else None)
                                for rid, v in result["by_rule"].items()},
                rule_set_version=version, promoted=promoted)
    log_event(task.log, "gate_findings_truth",
              f"{len(gated)} batches: found {result['found']}/{result['planted']} planted fiscal anomalies, "
              f"{len(result['false_positives'])} false positives, {len(result['gap_mismatches'])} gap mismatches"
              + (f", rule set {version} promoted" if promoted else ""),
              misses=result["misses"][:20], false_positives=result["false_positives"][:20],
              gap_mismatches=result["gap_mismatches"][:20], unexercised=result["unexercised"])
    task.check("nfe.findings_gate", result["passed"], observed=result["found"], threshold=result["planted"],
               message=f"rule set {version}: recall 100 % and no false positive per rule, authorizer gaps as the "
                       f"catalog says, every planted rule exercised",
               failing=[rid for rid, v in result["by_rule"].items() if not v["passed"]],
               other_versions=result["other_versions"])
    return {**result, "batches": gated, "promoted": promoted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--batch-id", action="append", help="batch to gate (repeatable; default: every audited one)")
    parser.add_argument("--no-promote", action="store_true", help="judge only, never promote the rule set")
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.spark import spark_session

        s = get_settings()
        with spark_session(TASK_ID, master=args.master, conf={"spark.sql.shuffle.partitions": "4"}) as spark:
            run_gate(task, spark, NfeLanding.from_uri(s.landing_uri), args.batch_id,
                     promote_on_pass=not args.no_promote)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="quality",
                    params={"batch_id": args.batch_id, "promote": not args.no_promote, "master": args.master})


if __name__ == "__main__":
    sys.exit(main())
