"""`current_step()`: the step API the LC 214 / RTC scripts were written against (datalabs), on lambda4's TaskRun.

The scripts ported from datalabs report volumes with `current_step().add(rows_out=...)`, overwrite values with
`set()` and record dimensions with `label()`. Here every call lands on the running TaskRun (pipelines/commons/task.py):

    counter names (TaskRun.COUNTERS)   -> TaskRun counters        (audit.task_run columns, Pushgateway metrics)
    anything else                      -> TaskRun.metric(...)     (audit.task_run.metrics jsonb)

`add()` sums counters and numeric metrics, `set()` overwrites, `label()` keeps every distinct value comma-joined.
Outside a TaskRun (a script run by hand without pipelines.commons.run_script, a unit test) it returns a step that
keeps the values in memory and persists nothing, so the scripts never need to know how they were started.
"""
from __future__ import annotations

from typing import Any

from pipelines.commons.task import COUNTERS, TaskRun, current_task


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


class Step:
    def __init__(self, task: TaskRun | None):
        self.task = task
        self.counters: dict[str, int] = {}
        self.metrics: dict[str, Any] = {}

    # identity (read by pipelines.commons.ai.llm_usage to link a call to its task)
    @property
    def persist(self) -> bool:
        return self.task is not None

    @property
    def pipeline(self) -> str | None:
        return self.task.pipeline if self.task else None

    @property
    def step(self) -> str | None:
        return self.task.task_id if self.task else None

    @property
    def run_id(self) -> str | None:
        return self.task.ctx.run_id if self.task else None

    @property
    def attempt(self) -> int | None:
        return self.task.attempt if self.task else None

    @property
    def dag_id(self) -> str | None:
        return self.task.ctx.dag_id if self.task else None

    # the datalabs API
    def add(self, **values: Any) -> Step:
        for key, value in values.items():
            if value is None:
                continue
            if key in COUNTERS:
                self.counters[key] = self.counters.get(key, 0) + int(value)
                if self.task:
                    self.task.add(**{key: int(value)})
            elif _is_number(value) and _is_number(self.metrics.get(key, 0)):
                self._metric(key, self.metrics.get(key, 0) + value)
            else:
                self._metric(key, value)
        return self

    def set(self, **values: Any) -> Step:
        for key, value in values.items():
            if key in COUNTERS:
                self.counters[key] = int(value) if value is not None else None
                if self.task:
                    self.task.set(**{key: self.counters[key]})
            else:
                self._metric(key, value)
        return self

    def label(self, **values: Any) -> Step:
        for key, value in values.items():
            if value is None:
                continue
            seen = [v for v in str(self.metrics.get(key, "")).split(",") if v]
            if str(value) not in seen:
                seen.append(str(value))
            self._metric(key, ",".join(seen))
        return self

    def _metric(self, key: str, value: Any) -> None:
        self.metrics[key] = value
        if self.task:
            self.task.metric(**{key: value})


_STEP: Step | None = None


def current_step() -> Step:
    """The step of the running TaskRun (a new adapter when the task changed), else an in-memory one."""
    global _STEP
    task = current_task()
    if _STEP is None or _STEP.task is not task:
        _STEP = Step(task)
    return _STEP
