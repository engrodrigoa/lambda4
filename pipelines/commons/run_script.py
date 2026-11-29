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
"""
from __future__ import annotations

import argparse
import os
import runpy
import sys

from pipelines.commons.task import TaskRun, TaskSkipped, run_task


class ScriptFailed(Exception):
    """The script exited with a code other than 0 / 99."""


def _code(exc: SystemExit) -> int:
    if exc.code is None:
        return 0
    if isinstance(exc.code, int):
        return exc.code
    print(exc.code, file=sys.stderr)          # sys.exit("message") semantics
    return 1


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
        try:
            runpy.run_module(module, run_name="__main__", alter_sys=True)
            code = 0
        except SystemExit as exc:
            code = _code(exc)
        task.metric(script=module, script_exit_code=code)
        if code == 99:
            # why it skipped (audit F1): the script says it when it knows better (e.g. optional_layer_missing)
            task.extra_metrics.setdefault("skip_reason", "up_to_date")
            raise TaskSkipped(f"{module}: nothing to do (exit 99)")
        if code != 0:
            raise ScriptFailed(f"{module} exited with code {code}")

    return run_task(body, pipeline=args.pipeline, task_id=task_id, layer=args.layer,
                    params={"script": module, "args": " ".join(rest)})


if __name__ == "__main__":
    sys.exit(main())
