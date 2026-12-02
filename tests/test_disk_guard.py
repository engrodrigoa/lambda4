"""Scratch guard without Spark: a fake session and a scripted free-space reading."""
import time

import pytest

from pipelines.commons import dq
from pipelines.commons.disk_guard import GIB, ScratchGuard


class FakeContext:
    def __init__(self):
        self.cancelled = 0

    def cancelAllJobs(self):  # noqa: N802 - Spark's name
        self.cancelled += 1


class FakeSpark:
    def __init__(self):
        self.sparkContext = FakeContext()


class FakeTask:
    def __init__(self):
        self.checks, self.extra_metrics = [], {}

    def check(self, name, passed, **kw):
        self.checks.append((name, passed, kw["observed"]))
        if not passed and dq.severity_of(name) is dq.Severity.BLOCK:
            raise dq.BlockingCheckFailed(name, kw.get("message", ""))
        return passed

    def metric(self, **kw):
        self.extra_metrics.update(kw)


def reader(*gib):
    """Free space readings in GiB; the last one repeats."""
    values = list(gib)

    def free(_paths):
        return int((values.pop(0) if len(values) > 1 else values[0]) * GIB)
    return free


def test_records_the_lowest_free_space_and_passes():
    spark, task = FakeSpark(), FakeTask()
    with ScratchGuard(spark, 25, task=task, interval_s=0.01, paths=[], free=reader(100, 80, 60, 70)):
        time.sleep(0.1)
    assert spark.sparkContext.cancelled == 0
    assert task.checks == [("spark.scratch_reserve", True, 60.0)]
    assert task.extra_metrics["scratch_min_free_gib"] == 60.0


def test_cancels_jobs_below_the_reserve_and_blocks():
    spark, task = FakeSpark(), FakeTask()
    with pytest.raises(dq.BlockingCheckFailed) as err:
        with ScratchGuard(spark, 25, task=task, interval_s=0.01, paths=[], free=reader(100, 50, 20, 10)):
            deadline = time.monotonic() + 5
            while not spark.sparkContext.cancelled and time.monotonic() < deadline:
                time.sleep(0.01)
            raise RuntimeError("Job 7 cancelled as part of cancellation of all jobs")   # what Spark raises
    assert spark.sparkContext.cancelled == 1
    assert task.checks[-1][:2] == ("spark.scratch_reserve", False)
    assert isinstance(err.value.__cause__, RuntimeError)                                  # the Spark error is kept


def test_refuses_to_start_below_the_reserve():
    spark, task = FakeSpark(), FakeTask()
    ran = False
    with pytest.raises(dq.BlockingCheckFailed):
        with ScratchGuard(spark, 25, task=task, interval_s=0.01, paths=[], free=reader(10)):
            ran = True
    assert ran is False


def test_other_errors_pass_through_without_a_check():
    spark, task = FakeSpark(), FakeTask()
    with pytest.raises(ValueError):
        with ScratchGuard(spark, 25, task=task, interval_s=0.01, paths=[], free=reader(100)):
            raise ValueError("bad data")
    assert task.checks == []


def test_without_a_task_it_raises_a_plain_error():
    with pytest.raises(RuntimeError, match="jobs cancelled"):
        with ScratchGuard(FakeSpark(), 25, interval_s=0.01, paths=[], free=reader(10)):
            pass
