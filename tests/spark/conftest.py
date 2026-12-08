"""Local Spark + Delta for tests: in-memory catalog, tables in a temp folder. Never touches /etc/spark or the lake."""
import os
import sys

import pytest

from pipelines.commons import settings


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    os.environ["SPARK_CONF_DIR"] = str(tmp_path_factory.mktemp("sparkconf"))   # empty: no cluster, no metastore
    os.environ.setdefault("SPARK_HOME", "/opt/spark")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("lambda4-tests")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.catalogImplementation", "in-memory")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.default.parallelism", "2")
               # Delta rebuilds its table snapshot after every commit, in 50 partitions by default
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "false")
               # 1 GiB served the suite until the NF-e audit tests (milestone 3c: full ingest + several audits and
               # MERGEs per test); with them the heap ran out at the end of the run, in whichever test came last
               .config("spark.driver.memory", "2g")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path, monkeypatch, spark):
    """A fresh lake root and fresh databases for each test."""
    monkeypatch.setenv("LAMBDA_LAKE_ROOT", (tmp_path / "lake").as_uri() + "/")
    settings.get_settings.cache_clear()
    for db in ("rfb_silver", "rfb_gold", "t"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    spark.sql(f"CREATE DATABASE rfb_silver LOCATION '{(tmp_path / 'lake' / 'silver').as_uri()}'")
    spark.sql(f"CREATE DATABASE rfb_gold LOCATION '{(tmp_path / 'lake' / 'gold').as_uri()}'")
    spark.sql(f"CREATE DATABASE t LOCATION '{(tmp_path / 'lake' / 't').as_uri()}'")
    yield tmp_path / "lake"
    settings.get_settings.cache_clear()
    # one session serves the whole suite and every test makes new tables: drop the cached DeltaLogs (snapshots of
    # tables in deleted temp folders) and cached frames, or the driver heap fills up after ~40 tests
    spark.catalog.clearCache()
    spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


@pytest.fixture(scope="session")
def rtc_snapshot():
    """The real RTC as nfe05 reads it (one repeatable-read transaction), for the NF-e audit and gold tests; skipped
    without the local Postgres (read-only)."""
    try:
        from pipelines.commons.pg import connect
        from pipelines.nfe.nfe05_ref_sync import read_rtc

        with connect() as conn:
            version, tables = read_rtc(conn)
    except Exception as exc:                                       # noqa: BLE001 - any connection problem
        pytest.skip(f"local Postgres ref_rtc not available: {exc}")
    if not tables["tributo_situacao_tributaria"][1]:
        pytest.skip("ref_rtc has no tributo_situacao_tributaria rows")
    return version, tables
