"""Run a script module that ends with `sys.exit(code)` inside a TaskRun: audit, metrics, logs and trace for free.

    python -m pipelines.commons.run_script --pipeline lc214 --task parse_dispositivos --layer silver \
        -- pipelines.lc214.lc02_parse --force

The LC 214 / RTC scripts (ported from datalabs) are plain CLIs with the exit-code contract 0 ok | 99 nothing to do |
anything else failed, and report through `current_step()` (pipelines/commons/step.py). This wrapper is lambda4's
equivalent of the datalabs observability runner: the script stays unchanged and runnable by hand, and under
Airflow it becomes a TaskRun (audit.task_run, Pushgateway, a span of the run's trace, SIGTERM recorded):

    exit 0      -> SUCCESS
    exit 99     -> SKIPPED (TaskSkipped), and the process exits 99 so Airflow marks the task skipped
    exit other  -> FAILED (the code is recorded in the error message), the process exits 1

Why an exit 99 skipped (`skip_reason` in audit.task_run.metrics, read by Grafana): "up to date" and "could not run"
(Ollama down, an upstream layer not current) are both exit 99, and telling them apart is the point. In order:

    1. the script said it: `current_step().set(skip_reason=...)` (lc06: up_to_date | optional_layer_missing)
    2. the last `log_event` code the script emitted before exiting (every skip path of the LC 214 / RTC scripts
       logs one: source_unchanged, llm_unavailable, law_not_loaded, bridge_not_current, ...), its message going
       to `skip_detail`; events of the wrapper's own TaskRun and of the shared plumbing loggers do not count
    3. `exit_99`: neutral, never a claim that the work was up to date
"""
from __future__ import annotations

import argparse
import logging
import os
import runpy
import sys

from pipelines.commons.logger import ROOT
from pipelines.commons.task import TaskRun, TaskSkipped, run_task

SKIP_FALLBACK = "exit_99"
SKIP_DETAIL_MAX = 500
# shared plumbing under the `lambda` logger: its events say how the process went, never why the script skipped
_PLUMBING = tuple(f"{ROOT}.{name}" for name in ("audit", "tracing", "metrics", "chain", "llm_usage", "ai.db",
                                                  "pipelines.commons"))


class ScriptFailed(Exception):
    """The script exited with a code other than 0 / 99."""


def _code(exc: SystemExit) -> int:
    if exc.code is None:
        return 0
    if isinstance(exc.code, int):
        return exc.code
    print(exc.code, file=sys.stderr)          # sys.exit("message") semantics
    return 1


class LastEvent(logging.Handler):
    """Remembers the last coded event (`log_event(logger, "code", ...)`) logged by the script under `lambda`."""

    def __init__(self, ignore: tuple[str, ...] = ()):
        super().__init__(level=logging.DEBUG)
        self.ignore = _PLUMBING + ignore
        self.event: str | None = None
        self.message: str | None = None

    def emit(self, record: logging.LogRecord) -> None:
        event = getattr(record, "event", None)
        if not event or event == "log" or any(record.name == n or record.name.startswith(n + ".")
                                              for n in self.ignore):
            return
        try:
            self.event, self.message = str(event), record.getMessage()
        except Exception:  # noqa: BLE001 - a bad log format must never change the task's outcome
            self.event, self.message = str(event), None


def skip_reason(task: TaskRun, last: LastEvent) -> None:
    """Fill `skip_reason` / `skip_detail` for an exit 99; a reason the script set itself wins."""
    task.extra_metrics.setdefault("skip_reason", last.event or SKIP_FALLBACK)
    if last.message:
        task.extra_metrics.setdefault("skip_detail", last.message[:SKIP_DETAIL_MAX])


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    script_args: list[str] = []
    if "--" in argv:
        i = argv.index("--")
        argv, script_args = argv[:i], argv[i + 1:]
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pipeline", required=True)
    ap.add_argument("--task", default=os.environ.get("AIRFLOW_CTX_TASK_ID"))
    ap.add_argument("--layer", default="ai")
    args = ap.parse_args(argv)
    if not script_args:
        ap.error("pass the module after --, e.g. -- pipelines.lc214.lc02_parse")
    module, *rest = script_args
    task_id = args.task or module.rsplit(".", 1)[-1]

    def body(task: TaskRun) -> None:
        sys.argv = [module, *rest]
        last = LastEvent(ignore=(task.log.name,))
        root = logging.getLogger(ROOT)
        root.addHandler(last)
        try:
            runpy.run_module(module, run_name="__main__", alter_sys=True)
            code = 0
        except SystemExit as exc:
            code = _code(exc)
        finally:
            root.removeHandler(last)
        task.metric(script=module, script_exit_code=code)
        if code == 99:
            skip_reason(task, last)          # why it skipped (audit F1): see the module docstring
            raise TaskSkipped(f"{module}: skipped (exit 99, {task.extra_metrics['skip_reason']})")
        if code != 0:
            raise ScriptFailed(f"{module} exited with code {code}")

    return run_task(body, pipeline=args.pipeline, task_id=task_id, layer=args.layer,
                    params={"script": module, "args": " ".join(rest)})


if __name__ == "__main__":
    sys.exit(main())
