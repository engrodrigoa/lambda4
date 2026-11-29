"""Owner rule (2026-11-28): every DAG declares catchup=False and new DAGs are created paused.

Static check of the DAG files (no Airflow import): a DAG that forgets catchup=False would backfill every missed
interval the moment it is unpaused. The scheduler default is also off (infra/airflow/scheduler-policy.env).
"""
import re
from pathlib import Path

DAGS = sorted((Path(__file__).resolve().parents[1] / "airflow" / "dags").glob("dag_*.py"))


def test_there_are_dags():
    assert DAGS


def test_every_dag_declares_catchup_false():
    missing = [p.name for p in DAGS if not re.search(r"catchup\s*=\s*False", p.read_text(encoding="utf-8"))]
    assert missing == [], f"declare catchup=False in {missing}"


def test_no_dag_turns_catchup_on():
    on = [p.name for p in DAGS if re.search(r"catchup\s*=\s*True", p.read_text(encoding="utf-8"))]
    assert on == []
