"""Gate: silver outcome of every file x the ground truth of its delivery batch (design 0003 §3.1, milestone 2).

    python -m pipelines.nfe.gates.silver_truth                    # every batch in silver that has a truth file
    python -m pipelines.nfe.gates.silver_truth --batch-id lote_x__0123456789ab

Not part of nfe_ingest: in production there is no ground truth (P5). Run by hand and by the tests after a load.
Reads `<LANDING_URI>/nfe/truth/<batch_id>.csv` (written by the simulator), loads it into `nfe_eval.manifest`
(replaceWhere per batch) and compares, file by file, the expected outcome with `nfe_silver.arquivo`:

    xml_corrompido / data anomaly X      -> quarantine with reason X  (X in silver_model NOTE/EVENT reasons)
    duplicada                            -> resend, or the quarantine reason of its note when the note is refused
    cancelada                            -> evento (the cancellation is kept)
    anything else (fiscal defects incl.) -> nota / evento: a fiscal inconsistency is never an entry rule

The criterion of milestone 2: every planted data anomaly caught with its reason (recall 100 % per anomaly) and no
file quarantined that was not planted (0 false positives). BLOCK `nfe.gate_silver_truth` otherwise; the per-anomaly
result goes to `nfe_eval.silver_gate` (one row per batch x anomaly x run) and to the task metrics.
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
from pipelines.nfe import silver_model as M
from pipelines.nfe.contract import PIPELINE, NfeLanding, valid_batch_id

TASK_ID = "gate_silver_truth"
EVAL_DATABASE = "nfe_eval"
MANIFEST_TABLE = f"{EVAL_DATABASE}.manifest"
GATE_TABLE = f"{EVAL_DATABASE}.silver_gate"
DATA_ANOMALIES = {"xml_corrompido", "chave_invalida", "chave_divergente_protocolo", "nao_autorizada",
                  "cnpj_emitente_invalido", "chave_conflitante", "evento_sem_nota"}
PRIORITY = ["xml_corrompido", "chave_invalida", "chave_divergente_protocolo", "nao_autorizada",
            "cnpj_emitente_invalido", "chave_conflitante", "evento_sem_nota", "duplicada", "cancelada"]


def read_truth(nl: NfeLanding, bid: str) -> list[dict[str, str]] | None:
    path = nl.truth / f"{bid}.csv"
    if not path.is_file():
        return None
    with path.open(encoding="utf-8", newline="") as f:
        return [{"file_name": r["arquivo"], "chave": r["chave"], "anomaly": r["anomalia"]} for r in csv.DictReader(f)]


def expected_outcomes(truth: list[dict[str, str]], files: dict[str, str]) -> dict[str, tuple[str, str | None]]:
    """file -> (outcome, reason) expected for every file of the batch. `files` = file_name -> doc_type."""
    labels: dict[str, set[str]] = {}
    refused_key: dict[str, str] = {}               # chave -> quarantine reason of a refused note (for its resends)
    for t in truth:
        labels.setdefault(t["file_name"], set()).add(t["anomaly"])
        if t["anomaly"] in DATA_ANOMALIES and t["anomaly"] != "evento_sem_nota":
            refused_key.setdefault(t["chave"], t["anomaly"])
    chave_of = {t["file_name"]: t["chave"] for t in truth}
    out: dict[str, tuple[str, str | None]] = {}
    for name, doc_type in files.items():
        mine = labels.get(name, set())
        first = next((a for a in PRIORITY if a in mine), None)
        if first in DATA_ANOMALIES:
            out[name] = ("quarantine", first)
        elif first == "duplicada":
            reason = refused_key.get(chave_of[name])
            out[name] = ("quarantine", reason) if reason else ("resend", None)
        elif first == "cancelada" or doc_type == "evento":
            out[name] = ("evento", None)
        else:
            out[name] = ("nota", None)
    return out


def compare(expected: dict[str, tuple[str, str | None]], actual: dict[str, tuple[str, str | None]]
            ) -> dict[str, Any]:
    planted, caught = Counter(), Counter()
    false_pos, misses = [], []
    for name, exp in expected.items():
        act = actual.get(name, ("missing", None))
        if exp[0] == "quarantine":
            planted[exp[1]] += 1
            if act == exp:
                caught[exp[1]] += 1
            else:
                misses.append({"file": name, "expected": list(exp), "actual": list(act)})
        elif act != exp:
            (false_pos if act[0] == "quarantine" else misses).append(
                {"file": name, "expected": list(exp), "actual": list(act)})
    extra = sorted(set(actual) - set(expected))
    misses.extend({"file": n, "expected": None, "actual": list(actual[n])} for n in extra)
    return {"planted": dict(planted), "caught": dict(caught), "false_positives": false_pos, "misses": misses,
            "passed": not false_pos and not misses}


def ensure_eval(spark) -> None:
    s = get_settings()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {EVAL_DATABASE} COMMENT 'NF-e ground truth and gate results (read "
              f"only by gate tasks)' LOCATION '{s.lake_uri(s.bucket_gold, 'nfe_eval')}/'")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {MANIFEST_TABLE} (_batch_id string, file_name string, chave string,
                  anomaly string, loaded_at timestamp) USING DELTA
                  LOCATION '{s.lake_uri(s.bucket_gold, 'nfe_eval', 'manifest')}'
                  COMMENT 'ground truth of each delivery batch, as written by the simulator'""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {GATE_TABLE} (_batch_id string, anomaly string, planted int,
                  caught int, false_positives int, misses int, passed boolean, run_id string,
                  checked_at timestamp) USING DELTA
                  LOCATION '{s.lake_uri(s.bucket_gold, 'nfe_eval', 'silver_gate')}'
                  COMMENT 'silver x ground truth per batch and anomaly, one row per gate run'""")


def gate_batch(task: TaskRun, spark, nl: NfeLanding, bid: str) -> dict[str, Any] | None:
    from pyspark.sql import functions as F

    if not valid_batch_id(bid):
        raise ValueError(f"unsafe batch_id {bid!r}")
    truth = read_truth(nl, bid)
    if truth is None:
        log_event(task.log, "gate_no_truth", f"{bid}: no ground truth file, not gated", batch_id=bid)
        return None
    now = datetime.now(UTC)
    (spark.createDataFrame([(bid, t["file_name"], t["chave"], t["anomaly"], now) for t in truth],
                           "_batch_id string, file_name string, chave string, anomaly string, loaded_at timestamp")
     .write.format("delta").mode("overwrite").option("replaceWhere", f"_batch_id = '{bid}'")
     .saveAsTable(MANIFEST_TABLE))
    rows = (spark.table(M.ARQUIVO_TABLE).where(F.col("_batch_id") == bid)
            .select("file_name", "doc_type", "outcome", "reason").collect())
    files = {r["file_name"]: r["doc_type"] for r in rows}
    actual = {r["file_name"]: (r["outcome"], r["reason"]) for r in rows}
    result = compare(expected_outcomes(truth, files), actual)
    anomalies = sorted(set(result["planted"]) | {fp["actual"][1] for fp in result["false_positives"]})
    gate_rows = [(bid, a, result["planted"].get(a, 0), result["caught"].get(a, 0),
                  sum(1 for fp in result["false_positives"] if fp["actual"][1] == a),
                  sum(1 for m in result["misses"] if m["expected"] and m["expected"][1] == a),
                  result["passed"], task.ctx.run_id, now) for a in anomalies]
    gate_rows.append((bid, "*", sum(result["planted"].values()), sum(result["caught"].values()),
                      len(result["false_positives"]), len(result["misses"]), result["passed"], task.ctx.run_id, now))
    (spark.createDataFrame(gate_rows, "_batch_id string, anomaly string, planted int, caught int, "
                                      "false_positives int, misses int, passed boolean, run_id string, "
                                      "checked_at timestamp")
     .write.format("delta").mode("append").saveAsTable(GATE_TABLE))
    log_event(task.log, "gate_silver_truth",
              f"{bid}: caught {sum(result['caught'].values())}/{sum(result['planted'].values())} planted data "
              f"anomalies, {len(result['false_positives'])} false positives, {len(result['misses'])} other "
              f"mismatches", batch_id=bid, planted=result["planted"], caught=result["caught"],
              false_positives=result["false_positives"][:20], misses=result["misses"][:20])
    return {**result, "batch_id": bid, "files": len(files)}


def run_gate(task: TaskRun, spark, nl: NfeLanding, batch_ids: list[str] | None = None) -> dict[str, Any]:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(M.ARQUIVO_TABLE):
        raise TaskSkipped("nfe_silver.arquivo does not exist yet")
    if not batch_ids:
        batch_ids = sorted(r["_batch_id"] for r in spark.table(M.ARQUIVO_TABLE).select("_batch_id").distinct()
                           .where(F.col("_batch_id").isNotNull()).collect())
    ensure_eval(spark)
    results = [r for r in (gate_batch(task, spark, nl, b) for b in batch_ids) if r is not None]
    if not results:
        raise TaskSkipped("no batch in silver has a ground-truth file")
    planted = sum(sum(r["planted"].values()) for r in results)
    caught = sum(sum(r["caught"].values()) for r in results)
    fps = sum(len(r["false_positives"]) for r in results)
    misses = sum(len(r["misses"]) for r in results)
    by_anomaly: dict[str, list[int]] = {}
    for r in results:
        for a, n in r["planted"].items():
            by_anomaly.setdefault(a, [0, 0])[0] += n
            by_anomaly[a][1] += r["caught"].get(a, 0)
    task.set(files_total=sum(r["files"] for r in results))
    task.metric(batches=len(results), planted=planted, caught=caught, false_positives=fps, misses=misses,
                recall_by_anomaly={a: round(c / p, 4) if p else None for a, (p, c) in by_anomaly.items()})
    task.check("nfe.gate_silver_truth", fps == 0 and misses == 0, observed=caught, threshold=planted,
               message=f"data anomalies caught {caught}/{planted}, false positives {fps}, other mismatches {misses}",
               batches=[{"batch_id": r["batch_id"], "passed": r["passed"]} for r in results])
    return {"batches": results, "planted": planted, "caught": caught, "false_positives": fps, "misses": misses}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--batch-id", action="append", help="batch to gate (repeatable; default: every batch)")
    parser.add_argument("--master", default=None, help="Spark master (default: spark-defaults.conf, the cluster)")
    args = parser.parse_args(argv)

    def body(task: TaskRun) -> None:
        from pipelines.commons.spark import spark_session

        s = get_settings()
        with spark_session(TASK_ID, master=args.master, conf={"spark.sql.shuffle.partitions": "4"}) as spark:
            run_gate(task, spark, NfeLanding.from_uri(s.landing_uri), args.batch_id)

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="quality",
                    params={"batch_id": args.batch_id, "master": args.master})


if __name__ == "__main__":
    sys.exit(main())
