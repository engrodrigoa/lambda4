"""DSN for the database tests: the local lab Postgres (socket + peer auth) unless LC214_TEST_DSN says otherwise.

lambda4 runs these tests by default (datalabs audit finding C1: they were always skipped in CI). Each test runs
inside a transaction that is rolled back, or deletes exactly the rows it wrote. Skipped only when Postgres is down
or `LC214_TEST_DSN=` (empty) turns them off.
"""
import os


def _dsn() -> str | None:
    dsn = os.environ.get("LC214_TEST_DSN", "dbname=lambda host=/var/run/postgresql connect_timeout=3")
    if not dsn:
        return None
    try:
        import psycopg2

        psycopg2.connect(dsn).close()
        return dsn
    except Exception:  # noqa: BLE001 - no database = skip, with the reason in the skip message
        return None


DSN = _dsn()
SKIP_REASON = "Postgres + pgvector not reachable (LC214_TEST_DSN)"
