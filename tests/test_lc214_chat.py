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


def test_meta_line_has_no_dangling_separator():
    assert logic.meta_line("sql", logic.Timing(None, None, None, None, None)) == "rota sql"
    assert logic.meta_line("vector", logic.Timing(None, None, 1.0, 2.0, 3.0, 12.0)) == \
        "rota vector · fila 12.0s · leitura do prompt 1.0s · geração 2.0s — total 3.0s"


def test_law_text_keeps_one_provision_per_line_and_escapes_markdown():
    text = "Art. 1. Caput R$ 10 e R$ 20:\n  I - um *dois*;\n    a) _três_\n\nArt. 2. Outro."
    md = logic.law_markdown(text)
    assert md.split("\n\n") == [
        "Art. 1. Caput R\\$ 10 e R\\$ 20:  \n    I - um \\*dois\\*;  \n"
        + " " * 8 + "a) \\_três\\_",
        "Art. 2. Outro."]
    assert logic.md_escape("custa R$ 5") == "custa R\\$ 5"


class _SlowLLM:
    model, model_digest = "m", "d"

    def __init__(self, release):
        self.release, self.calls = release, 0

    def generate(self, system, prompt, schema, options):
        self.calls += 1
        self.release.wait(5)
        return {"response": "{}"}


def test_the_gate_lets_one_call_through_and_shows_the_queue():
    import threading

    gate, release, waits = logic.Gate(), threading.Event(), []
    first = logic.GatedLLM(_SlowLLM(release), gate, "outra pergunta")
    second = logic.GatedLLM(_SlowLLM(release), gate, "outra pergunta",
                            on_wait=lambda w, h, held: waits.append(h) or release.set())
    assert first.model == "m" and first.model_digest == "d"            # the client's attributes pass through
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("first", first.generate("s", "p", {}, {})))
    t.start()
    while not gate.busy():
        pass
    assert gate.busy()[0] == "outra pergunta"
    second_reply = second.generate("s", "p", {}, {})
    t.join()
    assert waits and waits[0] == "outra pergunta"                      # the reader saw who holds the model
    assert second_reply["queue_s"] > 0 and out["first"]["queue_s"] == 0      # the wait is measured, the first did not wait
    assert gate.busy() is None


def test_the_gate_does_not_wait_when_told_not_to():
    import threading

    gate, release = logic.Gate(), threading.Event()
    t = threading.Thread(target=lambda: logic.GatedLLM(_SlowLLM(release), gate, "x").generate("s", "p", {}, {}))
    t.start()
    while not gate.busy():
        pass
    try:
        with gate.hold("warm", max_wait_s=0):
            raise AssertionError("must not get the model while it is busy")
    except logic.GateBusy:
        pass
    release.set()
    t.join()
    with gate.hold("warm", max_wait_s=0) as waited:
        assert waited == 0


def test_history_markdown_lists_the_classifications():
    md = logic.history_markdown([{"question": "q?", "answer": "a.", "outcome": "answered", "trace_id": "t1",
                                  "classes": {"codes": ["410002", "410026"]}}])
    assert "Classificações (cClassTrib) nesses dispositivos: 410002, 410026" in md


def test_rtc_outcome_card_and_number_warning():
    assert logic.outcome_of("rtc", True, None, "lookup") == "classification"
    assert logic.outcome_of("rtc", True, None, "question") == "answered"
    assert "classification" in logic.LINE_OUTCOMES and logic.OUTCOME_LABEL["classification"][0].startswith("Classif")
    assert logic.rtc_card_title(["200032"], "0d4b073da96db8d0") == (
        "Classificação oficial cClassTrib 200032 — dados da tabela da Receita, versão 0d4b073da96d")
    assert "75%" in logic.numbers_warning(["75%"]) and "Confira" in logic.numbers_warning(["75%"])
