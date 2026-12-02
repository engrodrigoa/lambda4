"""One trace per answer -> ai.lc214_trace (lambda4 ADR 0007, decision 6; datalabs audit finding O1).

Every call of lc06_generate.answer() - the golden run, the CLI, the chat app - writes one row: the question, the route,
the context the model saw, the tokens, where the time went (retrieval, model load, prompt, answer), the model's own
flag, the barrier that refused and the citations after resolution. It is the operational record that answers "why did
this answer come out this way?"; the golden run's report in the lake stays the evaluation record.

Rules (the same as every observability write in lambda4, ADR 0004):
* best-effort: a failed insert logs `lc214_trace_write_failed` and returns None; the answer is never lost for it;
* its own short connection (autocommit), never the caller's read session;
* `trace_id` goes in the log payload and in ai.llm_call.tags, never as a Loki label (cardinality);
* LC214_TRACE_RECORD=0 turns it off (unit tests).

    python -m pipelines.lc214.trace --prune 90      delete traces older than 90 days (the DAG runs it weekly)
    python -m pipelines.lc214.trace --last 5        print the last 5 traces (debugging from the terminal)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid
from datetime import UTC, datetime
from typing import Any

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.logger import get_logger, log_event  # noqa: E402

logger = get_logger("lc214_trace")

RETENTION_DAYS = int(os.getenv("LC214_TRACE_RETENTION_DAYS", "90"))
JSON_COLS = ("anchors", "context_art_ids", "hit_chunk_ids", "citations")
COLUMNS = ("trace_id", "started_at", "app", "session_id", "turn", "case_id", "phrasing", "question", "route",
           "anchors", "context_art_ids", "hit_chunk_ids", "top1_distance", "context_tokens", "model", "model_digest",
           "variant", "num_ctx", "prompt_tokens", "completion_tokens", "retrieval_ms", "load_ms", "prompt_eval_ms",
           "eval_ms", "total_ms", "answerable", "outcome", "refusal_reason", "citations", "answer", "fingerprint",
           "llm_call_id", "run_id", "task_id", "error", "queue_ms", "cclasstrib", "rtc_sha", "numeros_sem_fonte")


def recording_enabled() -> bool:
    return os.getenv("LC214_TRACE_RECORD", "1").strip().lower() not in ("0", "false", "no", "off")


def new_trace_id() -> str:
    return str(uuid.uuid4())


def now() -> datetime:
    return datetime.now(UTC)


def _ms(seconds: float | None) -> int | None:
    return round(seconds * 1000) if isinstance(seconds, (int, float)) else None


def outcome_of(route: str, answerable: bool, refusal: str | None, error: str | None = None,
               intent: str | None = None) -> str:
    if error:
        return "error"
    if route == "sql":
        return "structure"
    if route == "rtc" and intent == "lookup":                  # the official table's facts, no LLM (ADR 0010)
        return "classification"
    if refusal == "clarify":
        return "clarify"
    return "answered" if answerable else "refusal"


def row_from_answer(a, *, trace_id: str, started_at: datetime, app: str, retrieval_s: float | None,
                    total_s: float | None, hits: list | None = None, anchors: list | None = None,
                    model: str | None = None, model_digest: str | None = None, variant: str | None = None,
                    num_ctx: int | None = None, fingerprint: str | None = None, llm_call_id: str | None = None,
                    context: dict | None = None, error: str | None = None) -> dict[str, Any]:
    """The trace row of one lc06 Answer (duck-typed: anything with the Answer fields works)."""
    from pipelines.commons.step import current_step

    ctx, step = dict(context or {}), current_step()
    hits = list(hits or [])
    return {
        "trace_id": trace_id, "started_at": started_at, "app": app,
        "session_id": ctx.get("session_id"), "turn": ctx.get("turn"),
        "case_id": ctx.get("case"), "phrasing": ctx.get("phrasing"),
        "question": a.question, "route": a.route, "anchors": list(anchors or []),
        "context_art_ids": list(a.blocks), "hit_chunk_ids": [h.chunk_id for h in hits],
        "top1_distance": round(float(hits[0].distance), 6) if hits else None,
        "context_tokens": a.context_tokens or None,
        "model": model if a.llm_called else None, "model_digest": model_digest if a.llm_called else None,
        "variant": variant if a.llm_called else None, "num_ctx": num_ctx if a.llm_called else None,
        "prompt_tokens": a.prompt_eval_count, "completion_tokens": a.eval_count,
        "retrieval_ms": _ms(retrieval_s), "load_ms": _ms(a.load_s), "prompt_eval_ms": _ms(a.prompt_eval_s),
        "eval_ms": _ms(a.eval_s), "total_ms": _ms(total_s),
        "answerable": a.reply_answerable, "outcome": outcome_of(a.route, a.answerable, a.refusal, error, getattr(a, "intent", None)),
        "refusal_reason": a.refusal,
        "citations": [{"text": c.get("text"), "ids": c.get("ids"), "status": c.get("status")}
                      for c in a.counted] if a.llm_called or a.route in ("sql", "rtc") else [],
        "answer": a.answer, "fingerprint": fingerprint, "llm_call_id": llm_call_id,
        "run_id": step.run_id, "task_id": step.step, "error": error,
        "queue_ms": _ms(getattr(a, "queue_s", None)),
        "cclasstrib": list(getattr(a, "codes", None) or []) or None,
        "rtc_sha": getattr(a, "rtc_sha", None),
        "numeros_sem_fonte": list(getattr(a, "numbers_without_source", None) or []) or None,
    }


INSERT_SQL = (f"INSERT INTO ai.lc214_trace ({', '.join(COLUMNS)}) VALUES ("
              + ", ".join(f"%({c})s::jsonb" if c in JSON_COLS else f"%({c})s" for c in COLUMNS)
              + ") ON CONFLICT (trace_id) DO NOTHING")


def _connect():
    from pipelines.commons.ai.db import get_pg_connection

    conn = get_pg_connection(application_name="lambda4-lc214-trace")
    conn.autocommit = True
    return conn


def record(row: dict[str, Any]) -> str | None:
    """Insert one trace on a short connection of its own. Returns the trace_id, or None (never raises)."""
    if not recording_enabled():
        return None
    params = {c: row.get(c) for c in COLUMNS}
    for c in JSON_COLS:
        params[c] = json.dumps(params[c] if params[c] is not None else [], ensure_ascii=False, default=str)
    try:
        conn = _connect()
        try:
            with conn.cursor() as cur:
                cur.execute(INSERT_SQL, params)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 - observability is best-effort
        log_event(logger, "lc214_trace_write_failed", f"could not record trace {row.get('trace_id')}: {exc}",
                  level=logging.WARNING, trace_id=row.get("trace_id"))
        return None
    log_event(logger, "lc214_answer", f"{row['outcome']} ({row.get('refusal_reason') or row['route']}) in "
              f"{(row.get('total_ms') or 0) / 1000:.1f}s", level=logging.DEBUG, trace_id=row["trace_id"],
              route=row["route"], outcome=row["outcome"], app=row["app"])
    return row["trace_id"]


def set_feedback(trace_id: str, value: int, note: str | None = None) -> bool:
    """Chat: the reader's thumbs up (+1) / down (-1) on one answer."""
    try:
        conn = _connect()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE ai.lc214_trace SET feedback = %s, feedback_note = %s WHERE trace_id = %s",
                            (int(value), note, trace_id))
                return cur.rowcount == 1
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        log_event(logger, "lc214_trace_feedback_failed", f"{trace_id}: {exc}", level=logging.WARNING)
        return False


def prune(days: int = RETENTION_DAYS) -> int:
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM ai.lc214_trace WHERE started_at < now() - make_interval(days => %s)", (days,))
            return cur.rowcount
    finally:
        conn.close()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--prune", type=int, metavar="DAYS", help="delete traces older than DAYS")
    ap.add_argument("--last", type=int, metavar="N", help="print the last N traces")
    args = ap.parse_args(argv)
    if args.prune is not None:
        from pipelines.commons.step import current_step

        n = prune(args.prune)
        current_step().set(rows_out=n)
        log_event(logger, "lc214_trace_pruned", f"{n} trace(s) older than {args.prune} days deleted", deleted=n)
        return 0 if n else 99
    if args.last:
        conn = _connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT started_at, app, route, outcome, refusal_reason, total_ms, question, trace_id "
                            "FROM ai.lc214_trace ORDER BY started_at DESC LIMIT %s", (args.last,))
                for r in cur.fetchall():
                    print(f"{r[0]:%Y-%m-%d %H:%M:%S} {r[1]:<15} {r[2]:<9} {r[3]:<10} {r[4] or '':<18} "
                          f"{(r[5] or 0) / 1000:6.1f}s  {r[6][:70]}  {r[7]}")
        finally:
            conn.close()
        return 0
    ap.error("nothing to do: --prune DAYS or --last N")
    return 2


if __name__ == "__main__":
    sys.exit(main())
