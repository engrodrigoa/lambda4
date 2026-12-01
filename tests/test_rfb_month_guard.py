"""rfb00 month-order check and the rfb05 --skip-atual switch (no Spark, no S3)."""
import pytest

from pipelines.commons.dq import BlockingCheckFailed
from pipelines.commons.refmonth import RefMonth
from pipelines.commons.task import EXIT_SKIPPED, TaskRun
from pipelines.rfb import rfb00_preflight, rfb05_gold
from pipelines.rfb.silver_model import MODELS


def _check(ref: str, applied: dict[str, int]) -> None:
    task = TaskRun(pipeline="rfb", task_id="rfb00_preflight", layer="other", params={})
    rfb00_preflight.check_month_order(task, RefMonth.parse(ref), applied)


def test_fresh_silver_accepts_only_the_start_month():
    _check("2026-07", {})
    for ref in ("2026-08", "2026-09"):
        with pytest.raises(BlockingCheckFailed, match="baseline"):
            _check(ref, {})


def test_one_entity_behind_blocks_the_next_month_for_all():
    applied = dict.fromkeys(MODELS, 202608) | {"socios": 202607}
    _check("2026-08", applied)                              # finishes the month: socios apply, the others reapply
    with pytest.raises(BlockingCheckFailed, match="socios: block:gap"):
        _check("2026-09", applied)


def test_entity_that_never_got_the_start_month_blocks():
    applied = dict.fromkeys(MODELS, 202607)
    del applied["simples"]
    _check("2026-07", applied)
    with pytest.raises(BlockingCheckFailed, match="simples: block:baseline"):
        _check("2026-08", applied)


@pytest.mark.parametrize("target", rfb05_gold.ATUAL_TARGETS)
def test_skip_atual_exits_99_without_spark(monkeypatch, target):
    def no_spark(*_a, **_k):
        raise AssertionError("Spark must not start for a skipped target")

    monkeypatch.setattr(rfb05_gold, "spark_session", no_spark)
    assert rfb05_gold.main(["--ref-month", "2026-07", "--target", target, "--skip-atual"]) == EXIT_SKIPPED


def test_skip_atual_does_not_skip_the_monthly_tables(monkeypatch):
    started = []

    def fake_session(name, **_k):
        started.append(name)
        raise RuntimeError("stop here")

    monkeypatch.setattr(rfb05_gold, "spark_session", fake_session)
    rfb05_gold.main(["--ref-month", "2026-07", "--target", "fato_mudanca_cadastral", "--skip-atual"])
    assert started == ["rfb05_gold-fato_mudanca_cadastral"]
