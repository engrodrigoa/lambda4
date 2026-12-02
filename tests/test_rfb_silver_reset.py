"""rfb04 key churn rule and the silver_reset CLI guard (no Spark)."""
import pytest

from pipelines.commons import dq
from pipelines.commons.ctrl import InMemoryCtrl
from pipelines.rfb import rfb04_silver, silver_reset


def test_key_churn_sees_a_key_format_change():
    # socios 2026-08 before the PJ document fix: every PJ partner absent + new, the change rate did not see it
    m = {"unchanged_keys": 26_979_498, "changed_keys": 217_272, "absent_keys": 795_573, "new_keys": 949_628}
    assert rfb04_silver.key_churn(m) == pytest.approx(0.0284, abs=1e-4)
    assert rfb04_silver.key_churn(m) > rfb04_silver.KEY_CHURN_MAX
    assert rfb04_silver.key_churn({"unchanged_keys": 0, "changed_keys": 0, "absent_keys": 0}) == 0
    assert dq.severity_of("silver.key_churn") is dq.Severity.WARN


def test_reset_requires_the_table_name():
    with pytest.raises(SystemExit):
        silver_reset.main(["--entity", "socios", "--confirm", "socios"])
    with pytest.raises(SystemExit):
        silver_reset.main(["--entity", "domains", "--confirm", "cnae"])


def test_in_memory_delete_watermarks():
    ctrl = InMemoryCtrl()
    for layer, month in (("silver.socios", 202607), ("silver.socios", 202608), ("silver.simples", 202607)):
        ctrl.set_watermark({"pipeline": "rfb", "layer": layer, "ref_month": month, "status": "DONE"})
    assert ctrl.delete_watermarks("rfb", "silver.socios") == [202607, 202608]
    assert ctrl.last_applied("rfb", "silver.socios") is None
    assert ctrl.last_applied("rfb", "silver.simples") == 202607
