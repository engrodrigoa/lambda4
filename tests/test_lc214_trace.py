"""One trace per answer (ai.lc214_trace, ADR 0007 decision 6): what a row holds, and that a failed write never fails
the answer. The database test writes one row and deletes it."""
from pathlib import Path

import pytest

from pipelines.lc214 import trace as tr
from pipelines.lc214.lc06_generate import Answer
from tests.pg_dsn import DSN

DDL = Path(__file__).resolve().parents[1] / "infra/postgres/lc214_schema.sql"
VALID = {"artigo": "6", "dispositivo": "§ 2º", "text": "art. 6, § 2º", "ids": ["lc214-2025:art-6:par-2"],
         "status": "valid"}


class Hit:
    def __init__(self, chunk_id, distance):
        self.chunk_id, self.distance = chunk_id, distance


def _answered() -> Answer:
    return Answer("transferência entre filiais?", "vector", "question", answerable=True, answer="Sim (art. 6, § 2º).",
                  llm_called=True, citations=[VALID], blocks=["lc214-2025:art-6"], context_tokens=900,
                  reply_answerable=True, prompt_eval_count=1200, eval_count=80, load_s=0.5, prompt_eval_s=30.0,
                  eval_s=9.5)


def test_outcomes():
    assert tr.outcome_of("sql", True, None) == "structure"
    assert tr.outcome_of("clarify", False, "clarify") == "clarify"
    assert tr.outcome_of("vector", True, None) == "answered"
    assert tr.outcome_of("vector", False, "no_valid_citation") == "refusal"
    assert tr.outcome_of("vector", True, None, error="Boom") == "error"


def test_a_row_explains_the_answer():
    row = tr.row_from_answer(_answered(), trace_id="t1", started_at=tr.now(), app="lc214_chat", retrieval_s=0.03,
                             total_s=41.0, hits=[Hit("c1", 0.0912351), Hit("c2", 0.1)], anchors=[],
                             model="m", model_digest="d", variant="answer_default", num_ctx=6144, fingerprint="f",
                             llm_call_id="u", context={"session_id": "s", "turn": 2})
    assert (row["outcome"], row["route"], row["session_id"], row["turn"]) == ("answered", "vector", "s", 2)
    assert row["hit_chunk_ids"] == ["c1", "c2"] and row["top1_distance"] == 0.091235
    assert (row["retrieval_ms"], row["prompt_eval_ms"], row["eval_ms"], row["total_ms"]) == (30, 30000, 9500, 41000)
    assert row["citations"] == [{"text": "art. 6, § 2º", "ids": ["lc214-2025:art-6:par-2"], "status": "valid"}]
    assert (row["model"], row["prompt_tokens"], row["answerable"]) == ("m", 1200, True)
    assert row["queue_ms"] is None                                  # no gate: nothing waited


def test_the_chat_queue_wait_is_recorded():
    a = _answered()
    a.queue_s = 12.345
    row = tr.row_from_answer(a, trace_id="t3", started_at=tr.now(), app="lc214_chat", retrieval_s=0.01, total_s=60.0)
    assert row["queue_ms"] == 12345


def test_no_llm_no_model_fields():
    a = Answer("é ambíguo", "clarify", "question", refusal="clarify", answer="Qual artigo?")
    row = tr.row_from_answer(a, trace_id="t2", started_at=tr.now(), app="lc214_cli", retrieval_s=0.01, total_s=0.02,
                             model="m", variant="v", num_ctx=6144)
    assert (row["outcome"], row["model"], row["variant"], row["citations"]) == ("clarify", None, None, [])


def test_a_failed_write_never_fails_the_answer(monkeypatch):
    monkeypatch.setenv("LC214_TRACE_RECORD", "1")

    def down():
        raise OSError("database down")

    monkeypatch.setattr(tr, "_connect", down)
    row = tr.row_from_answer(_answered(), trace_id=tr.new_trace_id(), started_at=tr.now(), app="x", retrieval_s=0,
                             total_s=1)
    assert tr.record(row) is None


@pytest.mark.skipif(not DSN, reason="Postgres not reachable (LC214_TEST_DSN)")
def test_a_trace_lands_and_takes_feedback(monkeypatch):
    import psycopg2

    monkeypatch.setenv("LC214_TRACE_RECORD", "1")

    def connect():
        c = psycopg2.connect(DSN)
        c.autocommit = True
        return c

    monkeypatch.setattr(tr, "_connect", connect)
    conn = connect()
    with conn.cursor() as cur:
        cur.execute(DDL.read_text())
    trace_id = tr.new_trace_id()
    row = tr.row_from_answer(_answered(), trace_id=trace_id, started_at=tr.now(), app="test_lc214_trace",
                             retrieval_s=0.02, total_s=40.0, hits=[Hit("c1", 0.09)])
    try:
        assert tr.record(row) == trace_id and tr.record(row) == trace_id           # twice: one row
        assert tr.set_feedback(trace_id, -1, "faltou o § 3º")
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), max(outcome), max(feedback), max(citations->0->>'status') "
                        "FROM ai.lc214_trace WHERE trace_id = %s", (trace_id,))
            assert cur.fetchone() == (1, "answered", -1, "valid")
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM ai.lc214_trace WHERE app = 'test_lc214_trace'")
        conn.close()


def test_rtc_columns_and_the_classification_outcome():
    assert tr.outcome_of("rtc", True, None, intent="lookup") == "classification"
    assert tr.outcome_of("rtc", True, None, intent="question") == "answered"
    lookup = Answer("o que é a 200032?", "rtc", "lookup", answerable=True, answer="cClassTrib 200032: ...",
                    citations=[VALID], codes=["200032"], rtc_sha="0d4b073da96d")
    row = tr.row_from_answer(lookup, trace_id="t4", started_at=tr.now(), app="lc214_chat", retrieval_s=0, total_s=0)
    assert (row["outcome"], row["cclasstrib"], row["rtc_sha"], row["numeros_sem_fonte"]) == (
        "classification", ["200032"], "0d4b073da96d", None)
    assert row["citations"] and row["model"] is None                # the bridge provisions, no LLM
    a = _answered()
    a.numbers_without_source = ["75%"]
    row = tr.row_from_answer(a, trace_id="t5", started_at=tr.now(), app="lc214_chat", retrieval_s=0, total_s=1)
    assert row["numeros_sem_fonte"] == ["75%"] and row["cclasstrib"] is None
