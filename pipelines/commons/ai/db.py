"""Postgres connections for the AI steps (LC 214, RTC): psycopg2, the driver their SQL was written for.

The ported scripts use psycopg2 semantics on purpose (`with conn:` = one transaction, commit or rollback, the
connection stays open; `cursor.copy_expert`). Same DSN as every lambda4 data write: LAMBDA_PG_DSN, local socket +
peer auth, no password anywhere (pipelines/commons/settings.py).
"""
from __future__ import annotations

import logging
import sys
import time

from pipelines.commons.logger import get_logger, log_event
from pipelines.commons.settings import get_settings

logger = get_logger("ai.db")


def get_pg_connection(application_name: str = "lambda4-ai"):
    import psycopg2

    return psycopg2.connect(get_settings().pg_dsn, application_name=application_name)


def test_pg_connection() -> bool:
    """Fail fast before any work: one event with the real cause, exit 1."""
    t0 = time.perf_counter()
    try:
        conn = get_pg_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 - any cause has the same outcome, named in the event
        log_event(logger, "db_connection_failed", f"cannot connect ({get_settings().pg_dsn}): {str(exc).strip()}",
                  level=logging.ERROR, error_type=type(exc).__name__)
        sys.exit(1)
    log_event(logger, "db_connected", "connected", level=logging.DEBUG,
              latency_ms=round((time.perf_counter() - t0) * 1000, 1))
    return True
