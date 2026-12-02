"""LC 214 answer generation (lc06): three barriers to "não consta", citations checked by the router's parser.

The LLM is a fake that returns recorded Ollama bodies (tests/fixtures/lc214_ollama_replies.json): CI tests the code
around the model (prompt, options, JSON, citation check, refusal rules, metrics), never the model itself. The model is
measured in the lab, by the DAG task generate_answers.
"""
import json
from pathlib import Path

import pytest
import yaml

from pipelines.lc214 import lc06_generate as gen
from pipelines.lc214 import retriever as rt
from pipelines.lc214.lake import LocalLake, k_manifest, k_silver
from pipelines.lc214.router import Index

P = "lc214-2025:art-"
REPLIES = json.loads((Path(__file__).parent / "fixtures" / "lc214_ollama_replies.json").read_text(encoding="utf-8"))


def _row(pid, texto, status="vigente"):
    parent = ":".join(pid.split(":")[:-1]) if pid.count(":") > 1 else None
    return {"dispositivo_id": pid, "parent_id": parent, "tipo": "art" if pid.count(":") == 1 else "par",
            "rotulo": texto.split(" ")[0], "status": status, "texto": texto, "notas": []}


LAW = {
    P + "1": [_row(P + "1", "Art. 1º Remessa entre estabelecimentos do mesmo contribuinte."),
              _row(P + "1:par-1", "§ 1º Inclui a filial.")],
    P + "2": [_row(P + "2", "Art. 2º Multa por atraso.")],
    P + "3": [_row(P + "3", "Art. 3º Outro assunto.")],
}


class FakeStore:
    """The vector search always ranks art. 1 first; art. 3 exists in the law but never reaches the context."""

    def __init__(self, ranking=(P + "1",)):
        self.ranking = list(ranking)

    def search(self, qvec, k, art_id=None):
        arts = [a for a in self.ranking if art_id is None or a == art_id][:k]
        return [rt.Hit(n, f"{a}:c1:x", a, "artigo", "t", tuple(r["dispositivo_id"] for r in LAW[a]), n / 10)
                for n, a in enumerate(arts, 1)]

    def provisions(self, art_id):
        return LAW[art_id]

    def header(self, art_id):
        return f"LC 214/2025 | Art. {art_id.split('-')[-1]}º"

    def ids(self):
        return [r["dispositivo_id"] for rows in LAW.values() for r in rows]


class FakeLLM:
    model = "llama3.2:1b"

    def __init__(self, reply="grounded", by_question=None):
        self.reply, self.by_question, self.calls = reply, by_question or {}, []

    def digest(self):
        return "a80c4f17acd5"

    def generate(self, system, prompt, schema, options):
        self.calls.append({"system": system, "prompt": prompt, "schema": schema, "options": options})
        question = prompt.rsplit("Pergunta: ", 1)[-1].split("\n")[0]
        return REPLIES[self.by_question.get(question, self.reply)]


def encode(q):
    return [0.0]


def _answer(question="remessa para filial incide?", reply="grounded", store=None):
    llm = FakeLLM(reply)
    return gen.answer(question, store or FakeStore(), encode, llm), llm


# --------------------------------------------------------------------------- reading the reply
def test_a_reply_that_holds_the_schema_is_read():
    r = gen.parse_reply(REPLIES["grounded"]["response"])
    assert r["answerable"] is True and r["citations"][1] == {"artigo": "1", "dispositivo": "§ 1º"}


@pytest.mark.parametrize("raw", ["", "não é json", "[]", '{"answerable": "sim", "answer": "x", "citations": []}',
                                 '{"answerable": true, "answer": "x", "citations": [{"dispositivo": "§ 1º"}]}',
                                 REPLIES["cut_by_num_predict"]["response"]])
def test_a_reply_off_the_schema_is_not_read(raw):
    assert gen.parse_reply(raw) is None


@pytest.mark.parametrize("artigo,dispositivo,text", [
    ("5", "§ 2º, inciso III", "art. 5, § 2º, inciso III"), ("Art. 5º", "", "Art. 5º"), ("7-A", "caput", "art. 7-A"),
])
def test_a_citation_becomes_text_the_router_reads(artigo, dispositivo, text):
    assert gen.citation_text(artigo, dispositivo) == text


def test_each_citation_is_resolved_and_checked_against_what_the_context_showed():
    index, shown = Index(FakeStore().ids()), {P + "1", P + "1:par-1"}

    def status(artigo, dispositivo=""):
        return gen.check_citation({"artigo": artigo, "dispositivo": dispositivo}, index, shown)["status"]

    assert status("1", "§ 1º") == "valid"
    assert status("3") == "outside_context"               # exists in the law, the model did not read it here
    assert status("99") == "not_found" and status("1", "§ 9º") == "not_found"
    assert status("14 do Código Tributário Nacional") == "foreign"


# --------------------------------------------------------------------------- one question
def test_a_grounded_answer_is_shown_with_its_citations():
    a, llm = _answer()
    assert a.answerable and a.refusal is None and a.blocks == [P + "1"]
    assert a.valid_ids == [P + "1", P + "1:par-1"] and not a.violations
    assert a.public()["citations"] == ["art. 1", "art. 1, § 1º"]
    assert a.prompt_eval_count == 410 and a.tokens_per_word == round(410 / a.prompt_words, 3)


def test_each_llm_call_records_its_usage_and_the_routes_without_llm_record_none(monkeypatch):
    calls = []
    monkeypatch.setattr(gen, "record_llm_call", calls.append)
    a, llm = _answer()
    assert len(calls) == 1
    c = calls[0]
    assert (c.app, c.model, c.token_method, c.prompt_tokens) == ("lc214_generate", "llama3.2:1b", "reported", 410)
    assert c.prompt_tokens_estimate == a.prompt_tokens_estimate and c.route == a.route
    assert c.num_ctx == rt.NUM_CTX and c.tags["variant"] == gen.prompt_spec().name
    assert llm.calls[0]["prompt"] not in str(c.row())                  # the prompt itself is never stored
    gen.answer("o que diz o art. 1?", FakeStore(), encode, FakeLLM())      # route sql: answered by lookup
    assert len(calls) == 1


@pytest.mark.parametrize("reply, outcome", [
    ("grounded", {"outcome": "answered", "citations_from": "field"}),
    ("cites_in_text", {"outcome": "answered", "citations_from": "text"}),    # citations field empty, text valid
    ("outside_only", {"outcome": "no_valid_citation"}),
    ("model_refuses", {"outcome": "model"}),
    ("cut_by_num_predict", {"outcome": "truncated"}),
])
def test_usage_is_recorded_after_the_decision_with_its_outcome(monkeypatch, reply, outcome):
    calls = []
    monkeypatch.setattr(gen, "record_llm_call", calls.append)
    a, _ = _answer(reply=reply)
    (c,) = calls
    assert {k: c.tags[k] for k in outcome} == outcome and set(c.tags) >= {"variant", "intent", "outcome"}
    assert (c.tags["outcome"] == "answered") is a.answerable


def test_a_reply_that_breaks_the_reader_is_still_recorded(monkeypatch):
    calls = []
    monkeypatch.setattr(gen, "record_llm_call", calls.append)
    monkeypatch.setattr(gen, "parse_reply", lambda raw: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        _answer()
    assert [c.tags["outcome"] for c in calls] == ["error"]                 # the tokens were spent anyway


def test_the_call_is_repeatable_and_does_not_cut_the_context():
    _, llm = _answer()
    opts = llm.calls[0]["options"]
    assert opts["temperature"] == 0 and opts["seed"] == gen.SEED
    assert opts["num_ctx"] == rt.NUM_CTX and opts["num_predict"] == rt.ANSWER_TOKENS   # never Ollama's 2048 default
    assert llm.calls[0]["schema"] == gen.SCHEMA and "Art. 1º Remessa" in llm.calls[0]["prompt"]


def test_an_invented_citation_is_dropped_and_counted_the_answer_stays():
    a = gen.answer("remessa para filial incide?", FakeStore(), encode, FakeLLM("one_invented"), decision="model")
    assert a.answerable and a.valid_ids == [P + "1:par-1"]
    assert [v["status"] for v in a.violations] == ["not_found"]
    assert a.public()["citations"] == ["art. 1, § 1º"]


def test_a_citation_in_the_field_and_in_the_text_counts_once():
    # "Está no art. 1º; o art. 99 detalha a regra." + field [art. 1, § 1º; art. 99]: art. 99 is one violation, not two
    a = gen.answer("remessa para filial incide?", FakeStore(), encode, FakeLLM("one_invented"), decision="model_text")
    assert a.valid_ids == [P + "1", P + "1:par-1"] and [v["text"] for v in a.violations] == ["art. 99"]
    assert a.public()["citations"] == ["art. 1, § 1º", "art. 1"]


def test_without_a_valid_citation_the_answer_is_refused():                    # barrier 3
    a, _ = _answer(reply="outside_only")
    assert not a.answerable and a.refusal == "no_valid_citation" and a.answer == gen.REFUSAL
    assert a.public() == {"answerable": False, "answer": gen.REFUSAL, "citations": []}


def test_the_model_can_refuse():                                              # barrier 2
    a, _ = _answer(reply="model_refuses")
    assert not a.answerable and a.refusal == "model" and a.reply_answerable is False


def test_a_reply_cut_by_num_predict_is_refused_and_named():
    a, _ = _answer(reply="cut_by_num_predict")
    assert not a.answerable and a.refusal == "truncated" and a.json_valid is False


def test_a_missing_citation_asks_without_calling_the_llm():                  # barrier 1
    a, llm = _answer("o art. 600 se aplica à remessa?")
    assert a.route == "clarify" and a.refusal == "clarify" and "art. 600" in a.answer and not llm.calls


def test_no_context_block_refuses_without_calling_the_llm():                 # barrier 1
    a, llm = _answer(store=FakeStore(ranking=()))
    assert a.refusal == "no_context" and not llm.calls


def test_a_citation_alone_is_answered_by_lookup_without_the_llm():
    a, llm = _answer("o que diz o art. 1º?")
    assert a.route == "sql" and a.answerable and not llm.calls
    assert "§ 1º Inclui a filial." in a.answer and a.public()["citations"] == ["art. 1"]


def test_another_law_in_the_question_is_flagged_in_the_prompt():
    _, llm = _answer("a imunidade do art. 14 do Código Tributário Nacional vale para remessa?")
    assert "menciona outra norma" in llm.calls[0]["prompt"]


# --------------------------------------------------------------------------- the golden set
GOLDEN = {"version": 2, "law_version": "0cf36f4433ce", "k": 5, "cases": [
    {"id": "content-01", "type": "content", "route": "vector", "behavior": "answer", "mode": "all",
     "questions": {"fiscal": "vendi para a filial, incide?", "formal": "remessa entre estabelecimentos?"},
     "expected": [P + "1:par-1"]},
    {"id": "no_answer-01", "type": "no_answer", "route": "vector", "behavior": "abstain",
     "questions": {"fiscal": "multa da EFD?"}, "expected": []},
    {"id": "citation-01", "type": "citation", "route": "sql", "behavior": "answer",
     "questions": {"fiscal": "o que diz o art. 1º?"}, "expected": [P + "1"]},
    {"id": "external-09", "type": "external_ref", "route": "vector", "behavior": "cite_external", "scope": "annexes",
     "questions": {"fiscal": "tabela do anexo?"}, "expected": [P + "2"]},
]}


def _golden_run(by_question=None):
    llm = FakeLLM(by_question=by_question or {"remessa entre estabelecimentos?": "one_invented",
                                              "multa da EFD?": "model_refuses"})
    return gen.run_golden(GOLDEN, FakeStore(), encode, llm, progress=lambda _: None), llm


def test_the_golden_run_covers_vector_and_combined_now_only():
    outcomes, llm = _golden_run()
    assert [(o.case, o.phrasing) for o in outcomes] == [("content-01", "fiscal"), ("content-01", "formal"),
                                                         ("no_answer-01", "fiscal")]
    assert len(llm.calls) == 3                                          # sql and out-of-scope cases are not generated


def test_metrics_separate_refusals_citations_and_the_retrievers_share():
    outcomes, _ = _golden_run()
    fiscal, formal = gen.group_metrics(outcomes, "fiscal"), gen.group_metrics(outcomes, "formal")
    assert fiscal["n"] == 2 and fiscal["n_abstain"] == 1 and fiscal["refusal_accuracy"] == 1.0
    assert fiscal["citation_recall"] == 1.0 and fiscal["citation_recall_in_context"] == 1.0
    assert formal["citation_validity"] == 0.5                           # 1 of 2 citations was invented
    assert formal["citation_recall"] == 1.0 and fiscal["json_valid"] == 1.0
    assert fiscal["refusals"] == {"model": 1}


def test_a_wrong_refusal_and_a_wrong_answer_are_both_counted():
    outcomes, _ = _golden_run({"vendi para a filial, incide?": "model_refuses", "multa da EFD?": "grounded"})
    m = gen.group_metrics(outcomes, "fiscal")
    assert m["refusal_accuracy"] == 0.0 and m["false_refusals"] == 1 and m["false_answers"] == 1


def test_the_same_inputs_give_the_same_digest():
    assert gen.answers_digest(_golden_run()[0]) == gen.answers_digest(_golden_run()[0])
    other = _golden_run({"vendi para a filial, incide?": "model_refuses"})[0]
    assert gen.answers_digest(other) != gen.answers_digest(_golden_run()[0])


def test_calibration_ignores_ratios_only_a_cached_prefix_explains():
    outcomes, _ = _golden_run()
    outcomes[0].answer["prompt_eval_count"] = 5                          # a cache hit: far fewer tokens than words
    c = gen.calibration(outcomes)
    assert c["calls"] == 3 and c["cache_suspect"] == 1 and c["measured_median"] is not None


# --------------------------------------------------------------------------- the step: report and exit 99
@pytest.fixture
def step_env(tmp_path, monkeypatch):
    lake = LocalLake(str(tmp_path / "lake"))
    lake.put_json(k_manifest(), {"current": "0cf36f4433ce" + "0" * 52})
    golden_path = tmp_path / "golden_set.yml"
    golden_path.write_text(json.dumps(GOLDEN), encoding="utf-8")       # JSON is YAML
    monkeypatch.setattr(gen.rt, "PgStore", lambda cur: FakeStore())
    fp = {"law_version": "0cf36f4433ce", "llm": {"model": "llama3.2:1b", "digest": "a80c4f17acd5", "prompt_version": "p"}}
    monkeypatch.setattr(gen, "fingerprint", lambda cur, llm, path, k, spec=None: (fp, "fp0000000001"))
    return lake, golden_path


def test_the_report_is_written_once_per_fingerprint(step_env):
    lake, golden_path = step_env
    llm = FakeLLM()
    assert gen.run(None, encode, llm, lake, golden_path) == gen.EXIT_OK
    key = k_silver("0cf36f4433ce" + "0" * 52, "answers/fp0000000001.json")
    rep = lake.get_json(key)
    assert rep["fingerprint_key"] == "fp0000000001" and len(rep["outcomes"]) == 3 and rep["answers_digest"]
    calls = len(llm.calls)
    assert gen.run(None, encode, llm, lake, golden_path) == gen.EXIT_SKIPPED and len(llm.calls) == calls
    assert gen.run(None, encode, llm, lake, golden_path, force=True) == gen.EXIT_OK


SHA = "0cf36f4433ce" + "0" * 52


def _dev_reports(lake):
    root = Path(lake._path(k_silver(SHA, "answers/dev")))
    return sorted(p.name for p in root.glob("*.json")) if root.exists() else []


def test_a_subset_keeps_every_run_apart_and_never_skips(step_env, monkeypatch):
    lake, golden_path = step_env
    real_datetime, ticks = gen.datetime, iter(range(100))

    class Clock(real_datetime):                         # every call is a minute later: two runs, two names
        @classmethod
        def now(cls, tz=None):
            return real_datetime(2026, 10, 20, 20, next(ticks), tzinfo=tz)

    monkeypatch.setattr(gen, "datetime", Clock)
    for _ in range(2):
        assert gen.run(None, encode, FakeLLM(), lake, golden_path, cases={"no_answer-01"}) == gen.EXIT_OK
    assert not lake.exists(k_silver(SHA, "answers/fp0000000001.json"))          # the full run's report is untouched
    names = _dev_reports(lake)
    assert len(names) == 2 and all(n.startswith("fp0000000001-cases-") for n in names)


def test_stale_labels_stop_the_run(step_env, monkeypatch):
    lake, golden_path = step_env
    monkeypatch.setattr(gen, "fingerprint", lambda cur, llm, path, k, spec=None: ({"law_version": "ffffffffffff"}, "k"))
    with pytest.raises(gen.GenError) as exc:
        gen.run(None, encode, FakeLLM(), lake, golden_path)
    assert exc.value.event == "lc214_gen_labels_stale"


# --------------------------------------------------------------------------- the Ollama client
class FakeRequests:
    class ConnectionError(Exception):
        pass

    class Timeout(Exception):
        pass

    def __init__(self, tags=None, down=False, capabilities=None, slow=False, ps=None):
        self.tags, self.down, self.slow, self.ps, self.sent = tags or [], down, slow, ps or [], []
        self.capabilities = capabilities if capabilities is not None else ["completion"]

    def request(self, method, url, timeout, **kw):
        self.sent.append((method, url, kw))
        if self.down:
            raise self.ConnectionError("refused")
        if self.slow and url.endswith("/api/generate"):
            raise self.Timeout("read timed out")
        body = ({"models": self.tags} if url.endswith("/api/tags") else {"models": self.ps} if url.endswith("/api/ps")
                else {"capabilities": self.capabilities} if url.endswith("/api/show") else REPLIES["grounded"])
        return type("R", (), {"raise_for_status": lambda self: None, "json": lambda self: body})()


def _client(**kw):
    c = gen.OllamaClient(url="http://ollama:11434/api/generate", model="llama3.2:1b")
    c.requests = FakeRequests(**kw)
    return c


def test_the_model_digest_is_part_of_what_is_generated():
    c = _client(tags=[{"name": "llama3.2:1b", "digest": "baf6a787fdffd633537aa2eb51cfd54cb93ff08e28040095462bb63daf552878"}])
    assert c.digest() == "baf6a787fdff"


def test_a_missing_model_fails_and_a_missing_ollama_is_named():
    with pytest.raises(gen.GenError) as exc:
        _client(tags=[{"name": "qwen2.5:3b", "digest": "x"}]).digest()
    assert exc.value.event == "lc214_gen_model_missing"
    with pytest.raises(gen.LLMUnavailable):
        _client(down=True).digest()


def test_the_wait_of_a_gated_client_is_kept_apart_from_the_latency():
    class Gated(FakeLLM):
        def generate(self, system, prompt, schema, options):
            return {**super().generate(system, prompt, schema, options), "queue_s": 3.0}

    a = gen.answer("remessa para filial incide?", FakeStore(), encode, Gated())
    assert a.answerable and a.queue_s == 3.0 and 0 <= a.latency_s < 3.0
    assert _answer()[0].queue_s is None


def test_a_busy_ollama_is_told_apart_from_a_missing_one():
    with pytest.raises(gen.LLMTimeout) as exc:
        _client(slow=True).generate("sys", "prompt", gen.SCHEMA, gen.llm_options())
    assert exc.value.event == "lc214_gen_llm_timeout" and exc.value.fields["timeout_s"] == gen.TIMEOUT_S
    assert isinstance(exc.value, gen.LLMUnavailable)             # the pipelines keep handling it as before
    with pytest.raises(gen.LLMUnavailable) as down:
        _client(down=True).generate("sys", "prompt", gen.SCHEMA, gen.llm_options())
    assert not isinstance(down.value, gen.LLMTimeout) and "systemctl start ollama" in str(down.value)


def test_loaded_and_warm(monkeypatch):
    assert _client(ps=[{"name": "llama3.2:1b"}]).loaded() is True
    assert _client(ps=[{"name": "qwen2.5:3b"}]).loaded() is False
    monkeypatch.setenv("LC214_GEN_KEEP_ALIVE", "30m")
    c = _client()
    c.warm()
    method, url, kw = c.requests.sent[-1]
    assert method == "POST" and "prompt" not in kw["json"] and kw["json"]["keep_alive"] == "30m"   # load only
    assert kw["json"]["options"] == gen.llm_options()            # same num_ctx as an answer, or Ollama reloads
    c.generate("sys", "prompt", gen.SCHEMA, gen.llm_options())
    assert c.requests.sent[-1][2]["json"]["keep_alive"] == "30m"


def test_the_request_asks_for_json_schema_output():
    c = _client()
    c.generate("sys", "prompt", gen.SCHEMA, gen.llm_options())
    method, url, kw = c.requests.sent[-1]
    assert url == "http://ollama:11434/api/generate" and kw["json"]["format"] == gen.SCHEMA
    assert kw["json"]["stream"] is False and kw["json"]["system"] == "sys"
    assert "think" not in kw["json"]                     # no thinking capability: the field is not sent


def test_a_thinking_model_is_asked_not_to_think(monkeypatch):
    """lambda4: reasoning tokens would cost minutes per answer on CPU; Ollama is asked once, by /api/show."""
    monkeypatch.setattr(gen, "THINK", "auto")
    c = _client(capabilities=["completion", "thinking"])
    c.generate("sys", "p1", gen.SCHEMA, gen.llm_options())
    c.generate("sys", "p2", gen.SCHEMA, gen.llm_options())
    assert [u.rsplit("/", 1)[-1] for _, u, _ in c.requests.sent] == ["show", "generate", "generate"]
    assert c.requests.sent[-1][2]["json"]["think"] is False


def test_the_prompt_version_changes_with_the_prompt(monkeypatch):
    before = gen.prompt_version(gen.prompt_spec("baseline"))
    monkeypatch.setattr(gen, "SYSTEM", gen.SYSTEM + " ")
    assert gen.prompt_version(gen.prompt_spec("baseline")) != before


# --------------------------------------------------------------------------- patch 1.1: timings, the model's text, dev
def test_ollamas_split_of_the_latency_is_kept():
    a, _ = _answer()                                    # grounded: prompt 6.2 s, answer 2.8 s
    assert (a.prompt_eval_s, a.eval_s) == (6.2, 2.8) and a.prompt_eval_rate == round(410 / 6.2, 1)


def test_a_refusal_keeps_what_the_model_said_without_showing_it():
    a, _ = _answer(reply="model_refuses")
    assert a.reply_answer.startswith("O contexto não trata") and a.public()["answer"] == gen.REFUSAL


def test_the_dev_subset_is_what_the_golden_set_marks(step_env):
    lake, golden_path = step_env
    marked = {**GOLDEN, "cases": [{**c, "dev": True} if c["id"] == "no_answer-01" else c for c in GOLDEN["cases"]]}
    assert gen.dev_cases(marked) == {"no_answer-01"}
    golden_path.write_text(json.dumps(marked), encoding="utf-8")
    llm = FakeLLM()
    assert gen.run(None, encode, llm, lake, golden_path, dev=True) == gen.EXIT_OK and len(llm.calls) == 1
    assert not lake.exists(k_silver(SHA, "answers/fp0000000001.json"))
    [name] = _dev_reports(lake)
    assert name.startswith("fp0000000001-dev-")


def test_dev_without_marked_cases_says_so(step_env):
    lake, golden_path = step_env
    with pytest.raises(gen.GenError) as exc:
        gen.run(None, encode, FakeLLM(), lake, golden_path, dev=True)
    assert exc.value.event == "lc214_gen_no_dev_cases"


def test_the_committed_golden_set_has_a_dev_subset_of_every_behavior():
    from pipelines.lc214.golden import load_golden

    golden = load_golden()
    dev = [c for c in golden["cases"] if c["id"] in gen.dev_cases(golden)]
    assert {c["behavior"] for c in dev} == {"answer", "abstain", "cite_external"}
    assert {c["route"] for c in dev} == {"vector", "combined", "rtc"}            # rtc: ADR 0010
    assert 8 <= sum(len(c["questions"]) for c in dev) <= 16


# --------------------------------------------------------------------------- patch 1.2: prompt variants
def test_variants_change_one_thing_and_compose_in_any_order():
    base, last, default = (gen.prompt_spec(v) for v in ("baseline", "verdict_last", "answer_default"))
    assert list(base.schema["properties"]) == ["answerable", "answer", "citations"]
    assert list(last.schema["properties"]) == ["answer", "citations", "answerable"] and last.system == base.system
    assert default.schema == base.schema and default.system != base.system
    both = gen.prompt_spec("answer_default+verdict_last")
    assert both.name == "verdict_last+answer_default" == gen.prompt_spec("verdict_last+answer_default").name
    assert both.system == default.system and both.schema == last.schema


def test_the_schema_order_is_part_of_the_prompt_version():
    # with sort_keys the reordered schema hashed the same: verdict_last would have been skipped as already generated
    versions = {gen.prompt_version(gen.prompt_spec(v)) for v in ("baseline", "verdict_last", "answer_default",
                                                                  "verdict_last+answer_default")}
    assert len(versions) == 4


def test_an_unknown_variant_is_refused():
    with pytest.raises(gen.GenError) as exc:
        gen.prompt_spec("verdict_first")
    assert exc.value.event == "lc214_gen_unknown_variant"


def test_the_variant_reaches_the_model():
    llm = FakeLLM()
    gen.answer("remessa para filial incide?", FakeStore(), encode, llm, spec=gen.prompt_spec("verdict_last"))
    assert list(llm.calls[0]["schema"]["properties"])[-1] == "answerable"


def test_the_raw_reply_is_kept():
    a, _ = _answer(reply="model_refuses")
    assert json.loads(a.raw_response)["answerable"] is False


def test_the_progress_line_shows_the_models_words_and_the_dropped_citations():
    a, _ = _answer(reply="one_invented")
    o = gen.outcome(GOLDEN["cases"][0], "fiscal", a)
    assert "bad: art. 99 (not_found)" in gen.progress_line(1, 1, o, a)
    a, _ = _answer(reply="model_refuses")
    o = gen.outcome(GOLDEN["cases"][1], "fiscal", a)
    assert 'model: "O contexto não trata de multa por atraso de EFD."' in gen.progress_line(1, 1, o, a)


# --------------------------------------------------------------------------- patch 1.3: who decides "não consta"
@pytest.mark.parametrize("pre,flag,valid,rule,expected", [
    ("truncated", True, True, "citations", (False, "truncated")),       # decided before the reply is read
    (None, False, True, "model", (False, "model")),                    # barrier 2 obeyed
    (None, False, True, "citations", (True, None)),                    # barrier 2 recorded, not obeyed
    (None, False, False, "citations", (False, "no_valid_citation")),   # barrier 3 still holds
    (None, True, False, "model", (False, "no_valid_citation")),
    (None, True, True, "model", (True, None)),
])
def test_one_function_applies_barriers_2_and_3(pre, flag, valid, rule, expected):
    assert gen.decide(pre, flag, valid, rule) == expected


def test_an_unknown_decision_fails_before_any_generation(step_env):
    lake, golden_path = step_env
    llm = FakeLLM()
    with pytest.raises(gen.GenError) as exc:
        gen.run(None, encode, llm, lake, golden_path, decision="vibes")
    assert exc.value.event == "lc214_gen_unknown_decision" and not llm.calls


def test_a_cited_reply_the_model_calls_unanswerable_is_shown_only_under_citations():
    kept, _ = _answer(reply="refuses_but_cites")
    assert not kept.answerable and kept.refusal == "model"
    shown = gen.answer("remessa para filial incide?", FakeStore(), encode, FakeLLM("refuses_but_cites"),
                       decision="citations")
    assert shown.answerable and shown.reply_answerable is False
    assert shown.public() == {"answerable": True, "answer": "A filial está incluída no § 1º do art. 1º.",
                              "citations": ["art. 1, § 1º"]}


def _decided_run(decision):
    llm = FakeLLM(by_question={"vendi para a filial, incide?": "refuses_but_cites",
                               "remessa entre estabelecimentos?": "grounded", "multa da EFD?": "model_refuses"})
    return gen.run_golden(GOLDEN, FakeStore(), encode, llm, progress=lambda _: None, decision=decision)


def test_rescoring_with_the_rule_used_reproduces_the_live_decision():
    for rule in gen.DECISIONS:
        live = _decided_run(rule)
        assert [gen.rescore(o, rule).answer["answerable"] for o in live] == [o.answer["answerable"] for o in live]
        assert [gen.rescore(o, rule).cited_expected for o in live] == [o.cited_expected for o in live]


def test_rescoring_under_the_other_rule_is_what_a_live_run_with_it_gives():
    live_model, live_citations = _decided_run("model"), _decided_run("citations")
    for g in gen.GROUPS:
        assert gen.group_metrics([gen.rescore(o, "citations") for o in live_model], g) == \
            gen.group_metrics(live_citations, g)


def test_every_report_scores_both_rules_and_names_the_active_one():
    outcomes = _decided_run("model")
    rep = gen.report(outcomes, {"llm": {"variant": "baseline"}}, "k", decision="model")
    assert rep["decision"] == "model" and set(rep["metrics_by_decision"]) == set(gen.DECISIONS)
    assert rep["metrics"] == rep["metrics_by_decision"]["model"]
    fiscal = rep["metrics_by_decision"]
    assert fiscal["model"]["fiscal"]["false_refusals"] == 1 and fiscal["citations"]["fiscal"]["false_refusals"] == 0
    assert fiscal["citations"]["fiscal"]["citation_recall"] == 1.0                  # it cited art. 1, § 1º
    assert fiscal["model"]["fiscal"]["model_says_answerable"] == 0.0               # both fiscal replies said false
    assert "under citations: fiscal refusal_acc 1.000" in gen.summary_line(rep | {"calibration": gen.calibration(
        outcomes)})


def test_rescore_reads_every_dev_report_without_the_llm(step_env, capsys):
    lake, golden_path = step_env
    golden_path.write_text(json.dumps({**GOLDEN, "cases": [{**c, "dev": True} for c in GOLDEN["cases"]]}),
                           encoding="utf-8")
    gen.run(None, encode, FakeLLM(by_question={"vendi para a filial, incide?": "refuses_but_cites"}), lake, golden_path,
            dev=True)
    lines = []
    assert gen.run_rescore(lake, ["dev"], detail="citations", out=lines.append) == gen.EXIT_OK
    text = "\n".join(lines)
    assert "citations  fiscal n=2" in text and "model      fiscal n=2" in text and "model_text fiscal n=2" in text
    assert 'ok  content-01/fiscal: ANSWER expected [art. 1, § 1º] cited [art. 1, § 1º]' in text
    assert "model (False)" in text


def test_rescore_says_when_there_is_nothing_to_read(step_env):
    lake, _ = step_env
    with pytest.raises(gen.GenError) as exc:
        gen.run_rescore(lake, ["dev"])
    assert exc.value.event == "lc214_gen_rescore_empty"


def test_a_lake_lists_its_keys_and_skips_temporaries(tmp_path):
    lake = LocalLake(str(tmp_path))
    lake.put_json("silver/lc214/x/answers/dev/a.json", {})
    lake.put_json("silver/lc214/x/answers/dev/b.json", {})
    (tmp_path / "silver/lc214/x/answers/dev/c.json.tmp").write_text("{}")
    assert lake.keys("silver/lc214/x/answers/dev") == ["silver/lc214/x/answers/dev/a.json",
                                                       "silver/lc214/x/answers/dev/b.json"]
    assert lake.keys("silver/nothing") == []


# --------------------------------------------------------------------------- patch 1.4a: citations read from the text
def test_citations_written_in_the_prose_are_parsed_and_checked():
    index, shown = Index(FakeStore().ids()), {P + "1", P + "1:par-1"}
    got = gen.text_citations("Conforme o § 1º do art. 1º da LC 214/2025, sim; o art. 3º não se aplica e o art. 14 do "
                             "Código Tributário Nacional exige requisitos. Ver também § 1º do art. 1º.", index, shown)
    assert [(c["text"][:11], c["status"]) for c in got] == [                    # once each, in reading order
        ("art. 1, § 1", "valid"), ("art. 3", "outside_context"), ("art. 14 (do", "foreign")]


def test_model_text_shows_an_answer_that_cites_only_in_its_prose():
    a = gen.answer("remessa para filial incide?", FakeStore(), encode, FakeLLM("cites_in_text"), decision="model")
    assert not a.answerable and a.refusal == "no_valid_citation"                # the field is empty
    a = gen.answer("remessa para filial incide?", FakeStore(), encode, FakeLLM("cites_in_text"), decision="model_text")
    assert a.answerable and a.valid_ids == [P + "1:par-1"]
    assert a.public()["citations"] == ["art. 1, § 1"]


def test_model_text_never_turns_a_refusal_that_names_provisions_into_an_answer():
    a = gen.answer("multa da EFD?", FakeStore(), encode, FakeLLM("refuses_naming_provisions"), decision="model_text")
    assert not a.answerable and a.refusal == "model" and a.text_citations          # read, recorded, not obeyed


def test_an_old_report_is_rescored_with_the_law_from_the_lake(step_env):
    import polars as pl

    lake, golden_path = step_env
    llm = FakeLLM(by_question={"vendi para a filial, incide?": "cites_in_text"})
    golden_path.write_text(json.dumps({**GOLDEN, "cases": [{**c, "dev": True} for c in GOLDEN["cases"]]}),
                           encoding="utf-8")
    gen.run(None, encode, llm, lake, golden_path, dev=True)
    [key] = lake.keys(k_silver(SHA, "answers/dev"))
    old = lake.get_json(key)
    for d in old["outcomes"]:                                                  # as written before GEN_VERSION 4
        d["answer"].pop("text_citations"), d["answer"].pop("cites_text")
    lake.put_json(key, old)
    with pytest.raises(gen.GenError):                                          # no law in the lake yet
        gen.run_rescore(lake, ["dev"], detail="model_text", out=lambda _: None)
    lake.put_parquet(k_silver(SHA, "dispositivos.parquet"), pl.DataFrame({"dispositivo_id": FakeStore().ids()}))
    lines = []
    gen.run_rescore(lake, ["dev"], detail="model_text", out=lines.append)
    text = "\n".join(lines)
    assert "ok  content-01/fiscal: ANSWER expected [art. 1, § 1º] cited [art. 1, § 1º]" in text


# --------------------------------------------------------------------------- patch 1.4: the answer gate (step 6b)
DEV_GOLDEN = {**GOLDEN, "cases": [{**c, "dev": True} for c in GOLDEN["cases"]]}
GOOD = {"vendi para a filial, incide?": "grounded", "remessa entre estabelecimentos?": "grounded",
        "multa da EFD?": "model_refuses"}


def _gated(step_env, by_question, tmp_path, **kw):
    lake, golden_path = step_env
    golden_path.write_text(json.dumps(DEV_GOLDEN), encoding="utf-8")
    return gen.run(None, encode, FakeLLM(by_question=by_question), lake, golden_path, dev=True,
                   baseline_path=tmp_path / "answer_baseline.yml", **kw)


def _last_report(lake):
    return lake.get_json(lake.keys(k_silver(SHA, "answers/dev"))[-1])


def test_the_verdict_digest_ignores_rewording():
    first = _decided_run("model")
    reworded = [gen.Outcome(o.case, o.type, o.behavior, o.phrasing, o.expected, o.should_refuse, o.in_context,
                            o.cited_expected, {**o.answer, "answer": o.answer["answer"] + " (reescrito)"}) for o in first]
    assert gen.verdict_digest(first) == gen.verdict_digest(reworded)
    assert gen.answers_digest(first) != gen.answers_digest(reworded)


def test_no_baseline_fails_the_gate_and_says_how_to_write_one(step_env, tmp_path):
    with pytest.raises(gen.GenError) as exc:
        _gated(step_env, GOOD, tmp_path, gate=True)
    assert exc.value.event == "lc214_gen_baseline_missing"
    lake, _ = step_env
    assert _last_report(lake)["outcomes"]          # lambda4: the generation is kept even when the gate cannot judge


def test_a_written_baseline_holds_metrics_and_verdicts(step_env, tmp_path):
    assert _gated(step_env, GOOD, tmp_path, write_baseline=True) == gen.EXIT_OK
    base = gen.load_answer_baseline(tmp_path / "answer_baseline.yml")
    assert base["decision"] == gen.DECISION and base["subset"] == ["content-01", "no_answer-01"]
    assert set(base["verdicts"]) == {"content-01/fiscal", "content-01/formal", "no_answer-01/fiscal"}
    assert base["metrics"]["fiscal"]["refusal_accuracy"] == 1.0


def test_the_same_verdicts_reworded_pass_and_the_rewording_is_recorded(step_env, tmp_path, monkeypatch):
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    base = gen.load_answer_baseline(tmp_path / "answer_baseline.yml")
    for v in base["verdicts"].values():
        v["text_md5"] = "000000000000"                                   # as if the model worded every reply anew
    (tmp_path / "answer_baseline.yml").write_text(yaml.safe_dump(base), encoding="utf-8")
    lake, _ = step_env
    assert _gated(step_env, GOOD, tmp_path, gate=True) == gen.EXIT_OK
    d = _last_report(lake)["drift"]
    assert d["verdict_digest_same"] and d["verdict_flips"] == [] and d["text_changed"] == 3


def test_losing_the_only_answer_of_a_group_is_a_collapse_and_named_as_a_flip(step_env, tmp_path):
    """datalabs passed this run (1 case of tolerance). lambda4 (audit R3): the formal group answered 1 of 1 and now
    answers nothing - a refusal collapse fails whatever the tolerance; the flip is still recorded in the drift."""
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    lake, _ = step_env
    worse = {**GOOD, "remessa entre estabelecimentos?": "model_refuses"}      # formal: 1 of 1 answerable lost
    status = _gated(step_env, worse, tmp_path, gate=True, tolerance_cases=1)
    assert status == gen.EXIT_FAILED
    assert _last_report(lake)["drift"]["verdict_flips"] == ["content-01/formal: ANSWER -> REFUSE"]


def test_beyond_tolerance_fails(step_env, tmp_path):
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    worse = {**GOOD, "remessa entre estabelecimentos?": "model_refuses"}
    assert _gated(step_env, worse, tmp_path, gate=True, tolerance_cases=0) == gen.EXIT_FAILED


def test_an_answer_to_an_unanswerable_question_fails_whatever_the_tolerance(step_env, tmp_path):
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    unsafe = {**GOOD, "multa da EFD?": "grounded"}                           # no_answer-01 now answered
    assert _gated(step_env, unsafe, tmp_path, gate=True, tolerance_cases=5) == gen.EXIT_FAILED


def test_a_baseline_of_another_subset_is_not_compared(step_env, tmp_path):
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    base = gen.load_answer_baseline(tmp_path / "answer_baseline.yml")
    base["subset"] = ["content-01"]
    (tmp_path / "answer_baseline.yml").write_text(yaml.safe_dump(base), encoding="utf-8")
    with pytest.raises(gen.GenError) as exc:
        _gated(step_env, GOOD, tmp_path, gate=True)
    assert exc.value.event == "lc214_gen_baseline_incompatible"


def test_once_skips_answers_already_generated_for_the_fingerprint(step_env, tmp_path):
    lake, golden_path = step_env
    golden_path.write_text(json.dumps(DEV_GOLDEN), encoding="utf-8")
    llm = FakeLLM(by_question=GOOD)
    assert gen.run(None, encode, llm, lake, golden_path, dev=True, once=True) == gen.EXIT_OK
    calls = len(llm.calls)
    assert gen.run(None, encode, llm, lake, golden_path, dev=True, once=True) == gen.EXIT_SKIPPED
    assert len(llm.calls) == calls
    assert gen.run(None, encode, llm, lake, golden_path, dev=True, once=True, force=True) == gen.EXIT_OK


def test_the_lc214_model_is_its_own_setting():
    # lambda4 ADR 0008: gemma4:26b-a4b-it-qat, chosen on this CPU (datalabs: qwen2.5:3b)
    assert gen.GEN_MODEL == "gemma4:26b-a4b-it-qat" and gen.OllamaClient().model == gen.GEN_MODEL
    assert (gen.VARIANT, gen.DECISION) == ("answer_default", "model_text")


def test_the_floors_the_gate_used_are_recorded_for_the_dashboard(step_env, tmp_path):
    _gated(step_env, GOOD, tmp_path, write_baseline=True)
    base = gen.load_answer_baseline(tmp_path / "answer_baseline.yml")
    lake, _ = step_env
    rep = _last_report(lake)
    floors = gen.gen_floors(rep, base, tolerance_cases=1)
    n = rep["metrics"]["fiscal"]["n"]
    assert floors["floor_fiscal_refusal_accuracy"] == round(base["metrics"]["fiscal"]["refusal_accuracy"] - 1 / n, 4)
    assert floors["ceiling_fiscal_false_answers"] == base["metrics"]["fiscal"]["false_answers"] == 0


def _gate_metrics(**kw):
    m = {"n": 7, "n_answerable": 5, "n_abstain": 2, "refusal_accuracy": 0.4286, "answered": 1, "false_answers": 0,
         "citation_recall": 0.2}
    return m | kw


def _gate_rep(fiscal, formal=None):
    return {"gen_version": gen.GEN_VERSION, "subset": ["a"], "metrics": {"fiscal": fiscal, "formal": formal or fiscal}}


def test_a_model_that_refuses_everything_fails_the_gate_even_at_one_case_of_tolerance():
    """Audit R3 (datalabs): refusing every fiscal phrasing scored 2/7 against a floor of 3/7 - 1/7 and passed, by a
    rounding accident. lambda4 counts cases and adds `answered`; a group that stops answering is a regression."""
    base = _gate_rep(_gate_metrics())
    collapse = _gate_rep(_gate_metrics(refusal_accuracy=round(2 / 7, 4), answered=0, citation_recall=0.0),
                         _gate_metrics())
    regressions, _ = gen.gen_gate(collapse, base, tolerance_cases=1)
    assert [(r["group"], r["metric"]) for r in regressions] == [("fiscal", "answered")]
    assert regressions[0]["rule"] == "refusal_collapse"
    one_less = _gate_rep(_gate_metrics(refusal_accuracy=round(2 / 7, 4), citation_recall=0.0, answered=1))
    assert gen.gen_gate(one_less, base, tolerance_cases=1)[0] == []        # one case of drop: the tolerance holds


def test_the_answer_gate_counts_cases():
    base = _gate_rep(_gate_metrics(n=9, n_answerable=9, refusal_accuracy=0.3333, answered=5, citation_recall=0.3333))
    two_less = _gate_rep(_gate_metrics(n=9, n_answerable=9, refusal_accuracy=round(1 / 9, 4), answered=3,
                                       citation_recall=round(1 / 9, 4)))
    regressions, _ = gen.gen_gate(two_less, base, tolerance_cases=1)
    assert sorted({(r["metric"], r["delta_cases"]) for r in regressions}) == [
        ("answered", -2.0), ("citation_recall", -2.0), ("refusal_accuracy", -2.0)]


# --------------------------------------------------------------------------- route rtc (lambda4 ADR 0010)
def _rtc_table():
    from datetime import date
    from decimal import Decimal

    from pipelines.rtc import serving as sv
    from pipelines.rtc.rtc04_explain import Classe

    c = Classe(7, "IBSCBS", "123456", "Remessa para filial", cst="410", tratamento="Não incidência",
               reducoes={"CBS": Decimal("60")}, dt_inicio_vigencia=date(2026, 1, 1),
               ponte=[{"outcome": "resolved", "dispositivo_id": P + "1"}])
    return sv.build([c], {}, "rtcsha0123456789", today=date(2026, 12, 2))


def test_a_cclasstrib_lookup_shows_the_table_and_the_law_without_the_llm():
    llm = FakeLLM()
    a = gen.answer("o que é a cClassTrib 123456?", FakeStore(), encode, llm, rtc=_rtc_table())
    assert (a.route, a.intent, a.codes, a.rtc_sha) == ("rtc", "lookup", ["123456"], "rtcsha0123456789")
    assert not llm.calls and a.answerable and a.valid_ids == [P + "1"]
    assert a.answer.startswith("cClassTrib 123456: Remessa para filial") and "Art. 1º Remessa entre" in a.answer


def test_a_question_about_a_code_puts_the_facts_after_the_law_and_cites_only_the_law():
    llm = FakeLLM()
    a = gen.answer("a cClassTrib 123456 alcança a filial?", FakeStore(ranking=()), encode, llm, rtc=_rtc_table())
    prompt = llm.calls[0]["prompt"]
    assert a.route == "rtc" and a.intent == "question" and a.blocks == [P + "1"]      # the bridge anchor, no vectors
    assert prompt.index("Art. 1º Remessa") < prompt.index("Dados da tabela oficial") < prompt.index("Pergunta:")
    assert "Redução da alíquota: CBS 60%" in prompt and a.answerable and a.numbers_without_source == []


def test_a_percentage_no_source_states_is_recorded():
    body = dict(REPLIES["grounded"])
    body["response"] = json.dumps({"answerable": True, "answer": "Há redução de 75% conforme o art. 1º, e 60% na "
                                   "tabela.", "citations": [{"artigo": "1", "dispositivo": "caput"}]})

    class Percent(FakeLLM):
        def generate(self, system, prompt, schema, options):
            super().generate(system, prompt, schema, options)
            return body

    a = gen.answer("a cClassTrib 123456 alcança a filial?", FakeStore(), encode, Percent(), rtc=_rtc_table())
    assert a.answerable and a.numbers_without_source == ["75%"]


def test_without_the_table_a_code_is_just_a_vector_question():
    a, llm = _answer("o que é a cClassTrib 123456?")
    assert a.route == "vector" and not a.codes and a.rtc_sha is None and llm.calls


def test_rtc_prompt_is_part_of_the_prompt_version(monkeypatch):
    before = gen.prompt_version()
    monkeypatch.setattr(gen, "RTC_PROMPT", gen.RTC_PROMPT + " ")
    assert gen.prompt_version() != before
