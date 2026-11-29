"""The baseline ratchet (ADR 0009): a change may raise a baseline, never lower it without saying so."""
from pipelines.lc214 import baseline_ratchet as br

BASE = {"metrics": {"fiscal": {"n": 31, "n_context": 33, "success_at_k": 0.3871, "mrr": 0.4543,
                               "context_recall": 0.6515}}}


def _head(**kw):
    return {"metrics": {"fiscal": {**BASE["metrics"]["fiscal"], **kw}}}


def test_a_lower_baseline_is_flagged_in_cases():
    rows = br.compare(BASE, _head(success_at_k=round(11 / 31, 4)), ("success_at_k", "mrr", "context_recall"))
    lowered = [r for r in rows if r["lowered"]]
    assert [(r["metric"], r["delta_cases"]) for r in lowered] == [("success_at_k", -1.0)]


def test_raising_or_keeping_is_fine_and_rounding_is_not_a_drop():
    rows = br.compare(BASE, _head(success_at_k=round(14 / 31, 4), mrr=0.45429), ("success_at_k", "mrr"))
    assert not any(r["lowered"] for r in rows)
    assert [r["delta_cases"] for r in rows] == [2.0, 0.0]


def test_answer_counts():
    base = {"metrics": {"fiscal": {"n": 7, "n_answerable": 5, "answered": 2, "refusal_accuracy": 0.4286,
                                   "citation_recall": 0.2}}}
    head = {"metrics": {"fiscal": {"n": 7, "n_answerable": 5, "answered": 1, "refusal_accuracy": 0.4286,
                                   "citation_recall": 0.2}}}
    rows = br.compare(base, head, ("refusal_accuracy", "citation_recall", "answered"))
    assert [(r["metric"], r["lowered"]) for r in rows] == [
        ("refusal_accuracy", False), ("citation_recall", False), ("answered", True)]
