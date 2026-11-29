"""LC 214 chat: the pure helpers that decide what the page shows for an answer."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps" / "lc214_chat"))
import logic  # noqa: E402

CITES = [{"text": "art. 6, § 2º", "ids": ["lc214-2025:art-6:par-2"], "status": "valid"},
         {"text": "art. 6, § 2º", "ids": ["lc214-2025:art-6:par-2"], "status": "valid"},
         {"text": "art. 900", "ids": [], "status": "not_found"},
         {"text": "art. 12", "ids": ["lc214-2025:art-12"], "status": "outside_context"},
         {"text": "CTN art. 3", "ids": [], "status": "foreign"}]


def test_only_valid_citations_are_offered_each_once():
    assert logic.cited(CITES) == [{"id": "lc214-2025:art-6:par-2", "label": "art. 6, § 2º"}]


def test_dropped_citations_are_named_with_the_reason():
    assert logic.dropped(CITES) == ["art. 900 (not_found)", "art. 12 (outside_context)"]


def test_outcome_and_timing_line():
    assert logic.outcome_of("sql", True, None) == "structure"
    assert logic.outcome_of("clarify", False, "clarify") == "clarify"
    assert logic.outcome_of("vector", False, "model") == "refusal"
    assert logic.Timing(None, None, 31.2, 8.4, 40.1).line() == "leitura do prompt 31.2s · geração 8.4s — total 40.1s"


def test_history_markdown():
    md = logic.history_markdown([{"question": "q?", "answer": "a.", "outcome": "answered", "trace_id": "t1",
                                  "citations": [{"id": "x", "label": "art. 1"}]}])
    assert "## 1. q?" in md and "Fundamentos: art. 1" in md and "_trace t1 · Resposta_" in md
