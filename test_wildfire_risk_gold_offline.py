import pytest
import pandas as pd

import wildfire_risk_gold as gold


def test_offline_only_fetch_guard_rejects_cache_miss_without_http(monkeypatch):
    monkeypatch.setattr(gold, "OFFLINE_ONLY", True)

    def forbidden_request(*_args, **_kwargs):
        pytest.fail("offline-only mode attempted an HTTP request")

    monkeypatch.setattr(gold.requests, "get", forbidden_request)

    with pytest.raises(RuntimeError, match="offline_only_cache_miss_network_disabled"):
        gold.fetch_bytes("https://example.invalid/source")


def test_offline_only_can_use_firms_cache_without_loading_a_key(monkeypatch, tmp_path):
    monkeypatch.setattr(gold, "OFFLINE_ONLY", True)
    monkeypatch.setattr(gold, "ROOT", tmp_path)
    monkeypatch.setattr(gold, "dotenv_values", lambda _path: {})
    assert gold.firms_map_key() == ""


def test_normal_mode_still_requires_firms_key(monkeypatch, tmp_path):
    monkeypatch.setattr(gold, "OFFLINE_ONLY", False)
    monkeypatch.setattr(gold, "ROOT", tmp_path)
    monkeypatch.setattr(gold, "dotenv_values", lambda _path: {})
    with pytest.raises(ValueError, match="FIRMS_MAP_KEY_missing_from_dotenv"):
        gold.firms_map_key()


@pytest.mark.parametrize("value", [".", "..", "source_a,,source_b", "source_a,SOURCE_A", "CON"])
def test_gold_source_run_ids_reject_unsafe_empty_or_duplicate_values(value):
    with pytest.raises(ValueError):
        gold.safe_source_run_ids(value)


def test_offline_firms_cache_miss_fails_instead_of_becoming_partial_coverage(monkeypatch, tmp_path):
    monkeypatch.setattr(gold, "OFFLINE_ONLY", True)
    monkeypatch.setattr(gold, "START_DAY", pd.Timestamp("2022-01-02", tz="UTC"))
    monkeypatch.setattr(gold, "FIRE_FETCH_START_DAY", pd.Timestamp("2022-01-01", tz="UTC"))
    monkeypatch.setattr(gold, "TARGET_DATA_END_DAY", pd.Timestamp("2022-01-02", tz="UTC"))
    monkeypatch.setattr(
        gold, "firms_availability",
        lambda *_args: {"product": {"min_date": "2020-01-01", "max_date": "2030-01-01"}},
    )

    with pytest.raises(RuntimeError, match="offline_only_cache_miss_network_disabled"):
        gold.collect_firms(tmp_path, "", "107,11,109,15", source_dirs=[])
    assert not (tmp_path / "bronze" / "firms_coverage.partial.json").exists()
