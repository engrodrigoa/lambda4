"""pipelines.commons.run_script: a datalabs-style CLI as a TaskRun, and why an exit 99 skipped (`skip_reason`)."""
import json

from pipelines.commons.task import EXIT_FAILED, EXIT_OK, EXIT_SKIPPED


def _script(tmp_path, monkeypatch, name, body):
    """A throwaway datalabs-style CLI module `name` whose `__main__` runs `body` (indented 4 spaces)."""
    (tmp_path / f"{name}.py").write_text(
        "import sys\n"
        "from pipelines.commons.logger import get_logger, log_event\n"
        "from pipelines.commons.step import current_step\n"
        f"logger = get_logger('{name}')\n"
        "if __name__ == '__main__':\n" + body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


def _run_script(isolated_env, module, *args):
    from pipelines.commons import run_script
    code = run_script.main(["--pipeline", "test", "--task", "t1", "--", module, *args])
    files = (isolated_env / "logs" / "test").glob("*.jsonl")
    lines = [json.loads(x) for f in files for x in f.read_text().splitlines()]
    return code, next(x for x in reversed(lines) if x["event"] == "task_end")


def test_run_script_skip_reason_is_the_last_event_the_script_logged(isolated_env, monkeypatch):
    # the real case (rtc_ref explain, 2026-12-02): Ollama down, rtc04 logged llm_unavailable and exited 99
    mod = _script(isolated_env, monkeypatch, "skip_llm",
                  "    log_event(logger, 'explain_planned', 'planning')\n"
                  "    log_event(logger, 'llm_unavailable', 'Ollama not reachable at http://127.0.0.1:11434',"
                  " level=30)\n"
                  "    logger.info('plain line, no event code: ignored')\n"
                  "    sys.exit(99)\n")
    code, end = _run_script(isolated_env, mod)
    assert code == EXIT_SKIPPED and end["status"] == "SKIPPED"
    assert end["skip_reason"] == "llm_unavailable"
    assert end["skip_detail"] == "Ollama not reachable at http://127.0.0.1:11434"
    assert end["script_exit_code"] == 99


def test_run_script_skip_reason_set_by_the_script_wins(isolated_env, monkeypatch):
    mod = _script(isolated_env, monkeypatch, "skip_declared",
                  "    current_step().set(skip_reason='optional_layer_missing')\n"
                  "    log_event(logger, 'lc214_gen_llm_unavailable', 'no Ollama')\n"
                  "    sys.exit(99)\n")
    _, end = _run_script(isolated_env, mod)
    assert end["skip_reason"] == "optional_layer_missing" and end["skip_detail"] == "no Ollama"


def test_run_script_skip_reason_falls_back_to_a_neutral_value(isolated_env, monkeypatch):
    # no coded event from the script (plumbing events do not count): never claim it was up to date
    mod = _script(isolated_env, monkeypatch, "skip_silent",
                  "    from pipelines.commons.ai.llm_usage import logger as usage\n"
                  "    log_event(usage, 'llm_call_recorded', 'plumbing')\n"
                  "    print('nothing to say')\n"
                  "    sys.exit(99)\n")
    _, end = _run_script(isolated_env, mod)
    assert end["skip_reason"] == "exit_99" and "skip_detail" not in end


def test_run_script_success_and_failure_record_no_skip_reason(isolated_env, monkeypatch):
    ok = _script(isolated_env, monkeypatch, "script_ok", "    log_event(logger, 'done', 'ok')\n")
    code, end = _run_script(isolated_env, ok)
    assert code == EXIT_OK and "skip_reason" not in end
    bad = _script(isolated_env, monkeypatch, "script_bad", "    log_event(logger, 'oops', 'bad')\n    sys.exit(3)\n")
    code, end = _run_script(isolated_env, bad)
    assert code == EXIT_FAILED and end["status"] == "FAILED" and "skip_reason" not in end
