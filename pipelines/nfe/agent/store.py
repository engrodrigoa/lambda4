"""NF-e agent storage (ADR 0015 §7): one row per answer in `ai.nfe_report` (what was said, from which facts) and in
`ai.nfe_agent_trace` (how it was produced), and one row per golden case x pass in `ai.nfe_agent_eval` (the gate).
The agent creates the tables itself (idempotent DDL, read grants).

Best-effort like every audit sink (ADR 0001): a failed write never loses the answer; `PgStore.save` returns False
and the caller reports it. Tests pass a connection inside a transaction they roll back.
"""
from __future__ import annotations

import json
import logging
from typing import Any

from pipelines.commons.logger import get_logger, log_event

logger = get_logger("nfe.agent.store")

DDL = """
CREATE SCHEMA IF NOT EXISTS ai;
CREATE TABLE IF NOT EXISTS ai.nfe_report (
    report_id        uuid PRIMARY KEY,
    created_at       timestamptz NOT NULL DEFAULT now(),
    request          text NOT NULL,
    intent           text NOT NULL,
    params           jsonb NOT NULL DEFAULT '{}'::jsonb,
    outcome          text NOT NULL,          -- report | clarify | refused | delegated | out_of_scope
    reason           text,
    fact_pack        jsonb,
    fact_pack_sha    text,
    narrative        jsonb,
    report_md        text,
    writer           text,                   -- llm | template
    conferido        boolean,
    seal_reasons     jsonb NOT NULL DEFAULT '[]'::jsonb,
    guards           jsonb,
    model            text,
    model_digest     text,
    prompt_version   text,
    rule_set_version text,
    trace_id         text NOT NULL,
    llm_call_ids     text[] NOT NULL DEFAULT '{}',
    approved_at      timestamptz,            -- milestone 6: the auditor approves the text with its fact pack
    approved_by      text,
    approved_text    text
);
CREATE INDEX IF NOT EXISTS nfe_report_created_idx ON ai.nfe_report (created_at DESC);
CREATE INDEX IF NOT EXISTS nfe_report_sha_idx ON ai.nfe_report (fact_pack_sha);
CREATE TABLE IF NOT EXISTS ai.nfe_agent_trace (
    trace_id          text PRIMARY KEY,
    created_at        timestamptz NOT NULL DEFAULT now(),
    report_id         uuid,
    request           text NOT NULL,
    intent            text NOT NULL,
    outcome           text NOT NULL,
    reason            text,
    fact_pack_sha     text,
    queries           jsonb NOT NULL DEFAULT '[]'::jsonb,   -- name, params, rows, ms
    writer            text,
    attempts          jsonb NOT NULL DEFAULT '[]'::jsonb,   -- per LLM attempt: error, guard result, call id, ms
    prompt_tokens     integer,
    completion_tokens integer,
    catalog_ms        integer,
    llm_ms            integer,
    guard_ms          integer,
    total_ms          integer,
    numeros_sem_fonte jsonb NOT NULL DEFAULT '[]'::jsonb,   -- of the final narrative
    citation_violations jsonb NOT NULL DEFAULT '[]'::jsonb,
    rule_violations   jsonb NOT NULL DEFAULT '[]'::jsonb,
    llm_enabled       boolean,
    model             text,
    pipeline          text,
    task_id           text,
    run_id            text,
    context           jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS nfe_agent_trace_created_idx ON ai.nfe_agent_trace (created_at DESC);
CREATE TABLE IF NOT EXISTS ai.nfe_agent_eval (               -- the gate (eval.py): one row per case x pass
    eval_run_id    text NOT NULL,
    case_id        text NOT NULL,
    pass           text NOT NULL,                             -- llm_off | llm_on
    created_at     timestamptz NOT NULL DEFAULT now(),
    request        text NOT NULL,
    passed         boolean NOT NULL,
    failures       jsonb NOT NULL DEFAULT '{}'::jsonb,
    intent         text,
    outcome        text,
    writer         text,
    conferido      boolean,
    fact_pack_sha  text,
    trace_id       text,
    attempts       jsonb NOT NULL DEFAULT '[]'::jsonb,
    model          text,
    prompt_version text,
    PRIMARY KEY (eval_run_id, case_id, pass)
);
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_ro') THEN
    GRANT USAGE ON SCHEMA ai TO grafana_ro;
    GRANT SELECT ON ai.nfe_report, ai.nfe_agent_trace, ai.nfe_agent_eval TO grafana_ro;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dbeaver_ro') THEN
    GRANT USAGE ON SCHEMA ai TO dbeaver_ro;
    GRANT SELECT ON ai.nfe_report, ai.nfe_agent_trace, ai.nfe_agent_eval TO dbeaver_ro;
  END IF;
END $$;
"""

REPORT_COLS = ("report_id", "request", "intent", "params", "outcome", "reason", "fact_pack", "fact_pack_sha",
               "narrative", "report_md", "writer", "conferido", "seal_reasons", "guards", "model", "model_digest",
               "prompt_version", "rule_set_version", "trace_id", "llm_call_ids")
TRACE_COLS = ("trace_id", "report_id", "request", "intent", "outcome", "reason", "fact_pack_sha", "queries",
              "writer", "attempts", "prompt_tokens", "completion_tokens", "catalog_ms", "llm_ms", "guard_ms",
              "total_ms", "numeros_sem_fonte", "citation_violations", "rule_violations", "llm_enabled", "model",
              "pipeline", "task_id", "run_id", "context")
JSON_COLS = {"params", "fact_pack", "narrative", "seal_reasons", "guards", "queries", "attempts",
             "numeros_sem_fonte", "citation_violations", "rule_violations", "context"}


def _insert(table: str, cols: tuple[str, ...]) -> str:
    vals = ", ".join(f"%({c})s::jsonb" if c in JSON_COLS else f"%({c})s" for c in cols)
    return f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({vals})"


def _params(row: dict[str, Any], cols: tuple[str, ...]) -> dict[str, Any]:
    return {c: (json.dumps(row.get(c), ensure_ascii=False, default=str) if c in JSON_COLS and row.get(c) is not None
                else row.get(c)) for c in cols}


def ensure(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)


def insert(conn, report: dict[str, Any], trace: dict[str, Any]) -> None:
    with conn.cursor() as cur:
        cur.execute(_insert("ai.nfe_report", REPORT_COLS), _params(report, REPORT_COLS))
        cur.execute(_insert("ai.nfe_agent_trace", TRACE_COLS), _params(trace, TRACE_COLS))


class NullStore:
    def save(self, report: dict, trace: dict) -> bool:
        return False


class PgStore:
    """A connection of its own (autocommit; both rows in one transaction). `conn` injected in tests."""

    def __init__(self, conn=None):
        self.conn, self._ready = conn, False

    def save(self, report: dict, trace: dict) -> bool:
        try:
            if self.conn is None:
                from pipelines.commons.pg import connect

                self.conn = connect(application_name="lambda4-nfe-agent")
            if not self._ready:
                ensure(self.conn)
                self._ready = True
            if getattr(self.conn, "autocommit", False):
                with self.conn.transaction():
                    insert(self.conn, report, trace)
            else:
                insert(self.conn, report, trace)
            return True
        except Exception as exc:  # noqa: BLE001 - best-effort: the answer is already produced (ADR 0001)
            log_event(logger, "nfe_agent_store_failed", f"could not store report {report.get('report_id')}: {exc}",
                      level=logging.WARNING)
            return False
