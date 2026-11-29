"""LC 214 data health: the serving projections match the lake, and the gates really ran (lambda4 ADR 0007).

    python -m pipelines.lc214.health            (DAG task `health_checks`, after load + embed, before the gates)

Every check is a TaskRun.check (audit.dq_event, a log line, a span event); its severity lives in pipelines/commons/dq.py.
BLOCK stops the task and with it the gates downstream (datalabs ran these checks with fail_on="never": a red parity
alerted and the evaluation ran anyway on a half-loaded store, audit finding F2).

BLOCK (the store the gates would judge is not the lake's current version)
    lc214.serving_content_parity   ai.lc214_dispositivo == silver, by an aggregate hash of (id, row_hash): a COUNT
                                   cannot see a provision swapped for another (audit D6; datalabs ADR 0010 says so)
    lc214.serving_single_version   one (law version, parser version) in the serving tables
    lc214.vector_parity            the chunk ids in ai.lc214_chunk == chunks.parquet (set equality, by hash)
    lc214.vector_same_law          chunks and provisions come from the same law/parser, one embedding model
WARN (observability of the controls themselves: "how would I know if the gate did not run?", audit F1)
    lc214.retrieval_gate_liveness  the last evaluate_retrieval that JUDGED (passed / failed) is <= 8 days old
    lc214.answer_gate_liveness     the last generate_answers that judged, or was up to date, is <= 8 days old; an
                                   exit 99 because Ollama was down (skip_reason optional_layer_missing) does not count
    lc214.llm_usage_recorded       every LLM call of the last generation has its ai.llm_call row (best-effort writes)
    lc214.traces_recorded          every phrasing of the last generation has its ai.lc214_trace row
On the first run (no gate history yet) the liveness checks pass with `observed = null` and say so.
"""
from __future__ import annotations

import hashlib
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.task import TaskRun, run_task  # noqa: E402

LIVENESS_DAYS = float(os.getenv("LC214_GATE_LIVENESS_DAYS", "8"))


def _agg(pairs) -> str:
    return hashlib.md5("\n".join(f"{a}|{b}" for a, b in sorted(pairs)).encode()).hexdigest()


def serving_checks(task: TaskRun, cur, lake) -> None:
    from pipelines.lc214.lake import k_silver
    from pipelines.lc214.lc04_load import prepare_dispositivos, read_silver

    sha, parser_version, disp, _ = read_silver(lake)
    want = prepare_dispositivos(disp, sha, parser_version)
    cur.execute("SELECT dispositivo_id, row_hash FROM ai.lc214_dispositivo")
    have = cur.fetchall()
    lake_hash = _agg(zip(want["dispositivo_id"].to_list(), want["row_hash"].to_list(), strict=True))
    task.check("lc214.serving_content_parity", _agg(have) == lake_hash, observed=len(have), threshold=want.height,
               message=f"{len(have)} provisions served vs {want.height} in silver/{sha[:12]}"
                       + ("" if _agg(have) == lake_hash else ": content differs (run load_postgres)"))

    cur.execute("SELECT count(DISTINCT (source_sha256, parser_version)) FROM ai.lc214_dispositivo")
    versions = cur.fetchone()[0]
    task.check("lc214.serving_single_version", versions == 1, observed=versions, threshold=1,
               message=f"{versions} (law, parser) versions in ai.lc214_dispositivo")

    report = lake.get_json(k_silver(sha, "chunks_report.json"))
    chunks = lake.get_parquet(k_silver(sha, "chunks.parquet"))
    cur.execute("SELECT chunk_id FROM ai.lc214_chunk")
    stored = sorted(r[0] for r in cur.fetchall())
    ok = stored == sorted(chunks["chunk_id"].to_list())
    task.check("lc214.vector_parity", ok, observed=len(stored), threshold=report.get("chunks"),
               message=f"{len(stored)} vectors vs {report.get('chunks')} chunks" + ("" if ok else ": ids differ"))

    cur.execute("""SELECT (SELECT count(*) FROM (SELECT source_sha256, parser_version FROM ai.lc214_chunk
                                                UNION SELECT source_sha256, parser_version FROM ai.lc214_dispositivo) v),
                          (SELECT count(DISTINCT (embedding_model, chunker_version)) FROM ai.lc214_chunk),
                          (SELECT string_agg(DISTINCT embedding_model, ',') FROM ai.lc214_chunk)""")
    laws, models, model = cur.fetchone()
    task.check("lc214.vector_same_law", laws == 1 and models == 1, observed=laws + models, threshold=2,
               message=f"{laws} law/parser version(s) across chunks and provisions, {models} model/chunker(s) ({model})")
    task.metric(law_version=sha[:12], embedding_model=model, provisions=len(have), vectors=len(stored))


GATE_SQL = """
SELECT extract(epoch FROM now() - max(finished_at)) / 86400
FROM audit.task_run
WHERE pipeline = 'lc214' AND task_id = %s AND finished_at IS NOT NULL AND metrics->>'gate_verdict' = ANY(%s)
"""


def liveness_checks(task: TaskRun, cur) -> None:
    for name, task_id, verdicts in (
            ("lc214.retrieval_gate_liveness", "evaluate_retrieval", ["passed", "failed"]),
            ("lc214.answer_gate_liveness", "generate_answers", ["passed", "failed", "up_to_date"])):
        cur.execute(GATE_SQL, (task_id, verdicts))
        age = cur.fetchone()[0]
        if age is None:
            task.check(name, True, observed=None, threshold=LIVENESS_DAYS,
                       message=f"{task_id} has never judged yet: liveness starts with its first verdict")
            continue
        age = round(float(age), 2)
        task.check(name, age <= LIVENESS_DAYS, observed=age, threshold=LIVENESS_DAYS,
                   message=f"last {task_id} verdict {age:.1f} days ago (max {LIVENESS_DAYS:g})")


USAGE_SQL = """
WITH last AS (
    SELECT run_id, attempt, (metrics->>'llm_calls')::int AS calls, rows_in
    FROM audit.task_run
    WHERE pipeline = 'lc214' AND task_id = 'generate_answers' AND status = 'SUCCESS' AND metrics ? 'llm_calls'
    ORDER BY finished_at DESC LIMIT 1)
SELECT last.run_id, last.calls, last.rows_in,
       (SELECT count(*) FROM ai.llm_call c WHERE c.run_id = last.run_id AND c.task_id = 'generate_answers'
          AND c.attempt = last.attempt),
       (SELECT count(*) FROM ai.lc214_trace t WHERE t.run_id = last.run_id AND t.task_id = 'generate_answers')
FROM last
"""


def recording_checks(task: TaskRun, cur) -> None:
    cur.execute(USAGE_SQL)
    row = cur.fetchone()
    if row is None:
        task.check("lc214.llm_usage_recorded", True, message="no generation recorded yet")
        task.check("lc214.traces_recorded", True, message="no generation recorded yet")
        return
    run_id, calls, phrasings, usage_rows, trace_rows = row
    task.check("lc214.llm_usage_recorded", usage_rows >= (calls or 0), observed=usage_rows, threshold=calls,
               message=f"{usage_rows} ai.llm_call rows for {calls} LLM calls of {run_id}")
    task.check("lc214.traces_recorded", trace_rows >= (phrasings or 0), observed=trace_rows, threshold=phrasings,
               message=f"{trace_rows} traces for {phrasings} phrasings of {run_id}")


def main(task: TaskRun) -> None:
    from pipelines.commons.ai.db import get_pg_connection
    from pipelines.lc214.lake import lake_from_env

    conn = get_pg_connection(application_name="lambda4-lc214-health")
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '60s'")
            serving_checks(task, cur, lake_from_env())
            liveness_checks(task, cur)
            recording_checks(task, cur)
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(run_task(main, pipeline="lc214", task_id=os.environ.get("AIRFLOW_CTX_TASK_ID") or "health_checks",
                      layer="quality"))
