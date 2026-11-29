"""LC 214 lake: the same keys on a local folder (lambda4: the datalake disk); missing objects and buckets fail by name."""
import polars as pl
import pytest

from pipelines.lc214 import lake as lk


def _roundtrip(lake):
    key = lk.k_silver("a" * 64, "dispositivos.parquet")
    assert not lake.exists(key)
    lake.put_parquet(key, pl.DataFrame({"id": [1, 2]}))
    assert lake.exists(key) and lake.get_parquet(key)["id"].to_list() == [1, 2]
    lake.put_json(lk.k_manifest(), {"current": "a" * 64})
    assert lake.get_json(lk.k_manifest()) == {"current": "a" * 64}
    with pytest.raises(lk.LakeMissing):
        lake.get(lk.k_text("b" * 64))
    assert lake.get_json(lk.k_text("b" * 64), default={"x": 1}) == {"x": 1}


def test_keys_follow_the_medallion_layout():
    sha = "0cf36f4433ce" + "0" * 52
    assert lk.k_raw(sha) == "landing/lc214/raw/lc214_0cf36f4433ce.pdf"
    assert lk.k_text(sha) == "bronze/lc214/text/lc214_0cf36f4433ce.txt"
    assert lk.k_silver(sha, "chunks.parquet") == "silver/lc214/0cf36f4433ce/chunks.parquet"


def test_local_lake(tmp_path):
    _roundtrip(lk.LocalLake(str(tmp_path)))


def test_lake_from_env(tmp_path):
    assert isinstance(lk.lake_from_env(f"file://{tmp_path}"), lk.LocalLake)
    with pytest.raises(lk.LakeError) as e:
        lk.lake_from_env("/sem/esquema")
    assert e.value.event == "lake_misconfigured"
