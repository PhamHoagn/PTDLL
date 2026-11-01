from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

import build_operational_candidate as candidate
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    FEATURE_CONTRACT_ID,
    PREDICTOR_COLUMNS,
)


ARCHIVE_ID = "vintage_20261101T0000Z_20261031T0000Z_fixture01"
GOLD_ID = "gold_test"
ISSUE = pd.Timestamp("2026-11-01T00:00:00Z")
RUN = pd.Timestamp("2026-10-31T00:00:00Z")
RECEIVED = pd.Timestamp("2026-10-31T11:00:00Z")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_fixture(tmp_path, monkeypatch, *, received_at=RECEIVED):
    root = tmp_path
    archive_root = root / "data" / "wildfire_refresh" / "operational_sources"
    gold_root = root / "data" / "wildfire_risk"
    candidate_root = root / "data" / "wildfire_refresh" / "operational_candidates"
    archive_dir = archive_root / ARCHIVE_ID
    gold_dir = gold_root / GOLD_ID
    (archive_dir / "bronze").mkdir(parents=True)
    (archive_dir / "silver").mkdir(parents=True)
    (gold_dir / "silver").mkdir(parents=True)
    (gold_dir / "gold").mkdir(parents=True)

    monkeypatch.setattr(candidate, "ROOT", root)
    monkeypatch.setattr(candidate, "ARCHIVE_ROOT", archive_root)
    monkeypatch.setattr(candidate, "WILDFIRE_DATA_ROOT", gold_root)
    monkeypatch.setattr(candidate, "CANDIDATE_ROOT", candidate_root)

    points = pd.DataFrame([
        {"weather_grid_id": "w1", "requested_lat": 13.0, "requested_lon": 107.0},
        {"weather_grid_id": "w2", "requested_lat": 13.1, "requested_lon": 107.1},
    ])
    points_path = gold_dir / "silver" / "era5_daily.parquet"
    points.to_parquet(points_path, index=False)
    grid = pd.DataFrame([
        {"grid_id": "g1", "grid_version": "grid_v1", "weather_grid_id": "w1",
         "forest_fraction": 0.8, "elevation_center_m": 400.0, "slope_estimate_deg": 2.0,
         "center_lon": 107.0, "center_lat": 13.0, "weather_distance_km": 1.0},
        {"grid_id": "g2", "grid_version": "grid_v1", "weather_grid_id": "w1",
         "forest_fraction": 0.4, "elevation_center_m": 450.0, "slope_estimate_deg": 3.0,
         "center_lon": 107.05, "center_lat": 13.05, "weather_distance_km": 2.0},
        {"grid_id": "g3", "grid_version": "grid_v1", "weather_grid_id": "w2",
         "forest_fraction": 0.1, "elevation_center_m": 300.0, "slope_estimate_deg": 1.0,
         "center_lon": 107.1, "center_lat": 13.1, "weather_distance_km": 3.0},
    ])
    grid_path = gold_dir / "gold" / "grid_5000m.parquet"
    grid.to_parquet(grid_path, index=False)
    gold_manifest_path = gold_dir / "manifest.json"
    gold_manifest_path.write_text(json.dumps({
        "status": "complete",
        "run_id": GOLD_ID,
        "grid": {"forest_threshold": 0.2, "forest_eligible_cells": 2},
        "outputs": [
            {"name": points_path.relative_to(root).as_posix(),
             "sha256": _sha256(points_path), "bytes": points_path.stat().st_size},
            {"name": grid_path.relative_to(root).as_posix(),
             "sha256": _sha256(grid_path), "bytes": grid_path.stat().st_size},
        ],
    }), encoding="utf-8")

    weather_rows = []
    for weather_grid_id, lat, lon, base in (("w1", 13.0, 107.0, 10.0),
                                            ("w2", 13.1, 107.1, 30.0)):
        for hour in range(24):
            weather_rows.append({
                "weather_grid_id": weather_grid_id,
                "requested_lat": lat,
                "requested_lon": lon,
                "source_grid_distance_km": 0.5,
                "weather_run_time_utc": RUN.isoformat(),
                "issue_time_utc": ISSUE.isoformat(),
                "valid_time_utc": (ISSUE + pd.Timedelta(hour, unit="h")).isoformat(),
                "available_at_utc": received_at.isoformat(),
                "temperature_2m_c": base + hour,
                "relative_humidity_2m_pct": 50.0 + hour,
                "precipitation_mm": 1.0,
                "wind_speed_10m_ms": 2.0 + hour / 10,
            })
    weather_path = archive_dir / "silver" / "weather_hourly.parquet"
    pd.DataFrame(weather_rows).to_parquet(weather_path, index=False)
    weather_response = archive_dir / "bronze" / "openmeteo_single_run.json"
    weather_response.write_bytes(b'{"mocked":"provider response fixture"}')
    firms_response = archive_dir / "bronze" / "firms_data_availability.csv"
    firms_response.write_bytes(
        b"data_id,min_date,max_date\r\nVIIRS_NOAA20_SP,2018-04-01,2026-10-31\r\n"
    )
    relative_points = points_path.relative_to(root).as_posix()
    manifest = {
        "schema_version": 2,
        "archive_id": ARCHIVE_ID,
        "status": "complete",
        "training_ready": False,
        "issue_time_utc": ISSUE.isoformat(),
        "target_end_exclusive_utc": (ISSUE + pd.Timedelta(24, unit="h")).isoformat(),
        "gold_reference": {
            "gold_run_id": GOLD_ID,
            "weather_points_path": relative_points,
            "weather_points_sha256": _sha256(points_path),
            "gold_manifest_sha256": _sha256(gold_manifest_path),
            "grid_path": grid_path.relative_to(root).as_posix(),
            "grid_sha256": _sha256(grid_path),
            "location_count": 2,
        },
        "weather": {
            "model": "ecmwf_ifs",
            "run_initialization_time_utc": RUN.isoformat(),
            "forecast_hours_requested": 72,
            "response_received_at_utc": received_at.isoformat(),
            "response_path": "bronze/openmeteo_single_run.json",
            "response_sha256": _sha256(weather_response),
            "locations": 2,
            "core_values_complete": True,
            "model_identity_verified_by_response": True,
            "provider_publication_time_verified": False,
            "weather_input_locally_complete_and_received_by_issue_time": True,
        },
        "firms_availability": {
            "response_path": "bronze/firms_data_availability.csv",
            "response_sha256": _sha256(firms_response),
            "observed_at_utc": (ISSUE + pd.Timedelta(2, unit="h")).isoformat(),
            "datasets": [{"data_id": "VIIRS_NOAA20_SP", "min_date": "2018-04-01",
                          "max_date": "2026-10-31"}],
        },
        "artifacts": [{
            "path": "silver/weather_hourly.parquet",
            "sha256": _sha256(weather_path),
            "bytes": weather_path.stat().st_size,
            "rows": len(weather_rows),
        }],
    }
    (archive_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return archive_dir, gold_dir, candidate_root


def _rewrite_weather_and_archive_manifest(archive_dir, transform):
    weather_path = archive_dir / "silver" / "weather_hourly.parquet"
    frame = pd.read_parquet(weather_path)
    transform(frame)
    frame.to_parquet(weather_path, index=False)
    manifest_path = archive_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    artifact = next(item for item in manifest["artifacts"]
                    if item["path"] == "silver/weather_hourly.parquet")
    artifact["sha256"] = _sha256(weather_path)
    artifact["bytes"] = weather_path.stat().st_size
    artifact["rows"] = len(frame)
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")


def test_build_candidate_joins_forecast_to_forest_grid_and_keeps_label_pending(tmp_path, monkeypatch):
    archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)
    source_manifest_sha256 = _sha256(archive_dir / "manifest.json")

    frame, manifest = candidate.build_candidate(ARCHIVE_ID)

    assert len(frame) == 2
    assert frame.grid_id.tolist() == ["g1", "g2"]
    assert frame.weather_grid_id.tolist() == ["w1", "w1"]
    assert frame.forecast_temperature_mean_24h_c.eq(21.5).all()
    assert frame.forecast_temperature_max_24h_c.eq(33.0).all()
    assert frame.forecast_precipitation_sum_24h_mm.eq(24.0).all()
    assert frame.issue_time_utc.eq(ISSUE).all()
    assert frame.target_end_exclusive_utc.eq(ISSUE + pd.Timedelta(24, unit="h")).all()
    assert frame.label_detection_any.isna().all()
    assert frame.label_status.eq("pending_observation").all()
    assert frame.label_available_at_utc.isna().all()
    assert frame.label_vintage_id.isna().all()
    assert frame.training_ready.eq(False).all()
    assert frame.weather_provider_publication_time_verified.eq(False).all()
    assert frame.weather_asof_status.eq(
        "collector_recorded_available_by_issue_provider_publication_unverified"
    ).all()
    assert all(str(frame[column].dtype) == "float32" for column in PREDICTOR_COLUMNS)
    assert manifest["feature_contract_id"] == FEATURE_CONTRACT_ID
    assert manifest["predictor_columns"] == list(PREDICTOR_COLUMNS)
    assert manifest["status"] == "candidate_only"
    assert manifest["training_ready"] is False
    assert manifest["weather"]["response_received_by_issue_time"] is True
    assert manifest["weather"]["availability_semantics"] == FEATURE_AVAILABILITY_SEMANTICS
    assert manifest["source_archive"]["firms_availability_role"] == "coverage_metadata_only_not_a_label_source"
    assert manifest["source_archive"]["archive_manifest_sha256"] == source_manifest_sha256


def test_candidate_write_is_separate_and_hashes_its_output(tmp_path, monkeypatch):
    archive_dir, _gold_dir, candidate_root = _write_fixture(tmp_path, monkeypatch)
    source_manifest_sha256 = _sha256(archive_dir / "manifest.json")
    frame, manifest = candidate.build_candidate(ARCHIVE_ID)

    output_dir = candidate.write_candidate(ARCHIVE_ID)

    assert output_dir == candidate_root / ARCHIVE_ID
    assert _sha256(archive_dir / "manifest.json") == source_manifest_sha256
    output_manifest = json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))
    artifact = output_manifest["artifacts"][0]
    candidate_file = output_dir / artifact["path"]
    assert artifact["sha256"] == _sha256(candidate_file)
    assert artifact["rows"] == 2
    assert output_manifest["training_ready"] is False
    assert pd.read_parquet(candidate_file).label_detection_any.isna().all()
    with pytest.raises(FileExistsError, match="candidate_output_already_exists"):
        candidate.write_candidate(ARCHIVE_ID)


def test_candidate_rejects_corrupted_weather_artifact(tmp_path, monkeypatch):
    archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)
    weather_path = archive_dir / "silver" / "weather_hourly.parquet"
    weather_path.write_bytes(weather_path.read_bytes() + b"corruption")

    with pytest.raises(ValueError, match="operational_archive_artifact_sha256_mismatch"):
        candidate.build_candidate(ARCHIVE_ID)


def test_candidate_rejects_gold_grid_replacement_after_archive(tmp_path, monkeypatch):
    _archive_dir, gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)
    grid_path = gold_dir / "gold" / "grid_5000m.parquet"
    grid = pd.read_parquet(grid_path)
    grid.loc[0, "forest_fraction"] = 0.7
    grid.to_parquet(grid_path, index=False)
    gold_manifest_path = gold_dir / "manifest.json"
    gold_manifest = json.loads(gold_manifest_path.read_text(encoding="utf-8"))
    grid_entry = next(item for item in gold_manifest["outputs"]
                      if item["name"].endswith("grid_5000m.parquet"))
    grid_entry["sha256"] = _sha256(grid_path)
    grid_entry["bytes"] = grid_path.stat().st_size
    gold_manifest_path.write_text(json.dumps(gold_manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="candidate_gold_manifest_sha256_mismatch"):
        candidate.build_candidate(ARCHIVE_ID)


def test_candidate_rejects_weather_received_after_issue_time(tmp_path, monkeypatch):
    after_issue = ISSUE + pd.Timedelta(1, unit="h")
    archive_dir, _gold_dir, _candidate_root = _write_fixture(
        tmp_path, monkeypatch, received_at=after_issue
    )

    with pytest.raises(ValueError, match="candidate_weather_received_after_issue"):
        candidate.build_candidate(ARCHIVE_ID)


def test_candidate_rejects_naive_parquet_timestamps(tmp_path, monkeypatch):
    archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)

    def remove_timezone(frame):
        frame["available_at_utc"] = (
            pd.to_datetime(frame["available_at_utc"], utc=True).dt.tz_localize(None)
        )

    _rewrite_weather_and_archive_manifest(archive_dir, remove_timezone)
    with pytest.raises(ValueError, match="candidate_weather_available_at_must_be_utc"):
        candidate.build_candidate(ARCHIVE_ID)


@pytest.mark.parametrize("distance", [-0.1, float("-inf")])
def test_candidate_rejects_invalid_weather_grid_snap_distance(tmp_path, monkeypatch, distance):
    archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)

    def set_invalid_distance(frame):
        frame.loc[0, "source_grid_distance_km"] = distance

    _rewrite_weather_and_archive_manifest(archive_dir, set_invalid_distance)
    with pytest.raises(ValueError, match="candidate_weather_grid_snap_distance_invalid"):
        candidate.build_candidate(ARCHIVE_ID)


def test_candidate_rejects_archive_path_escape(tmp_path, monkeypatch):
    archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)
    manifest_path = archive_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["weather"]["response_path"] = "..\\outside.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="weather_response_path_invalid"):
        candidate.build_candidate(ARCHIVE_ID)


def test_candidate_manifest_cannot_be_read_as_trainable_gold(tmp_path, monkeypatch):
    _archive_dir, _gold_dir, _candidate_root = _write_fixture(tmp_path, monkeypatch)
    frame, manifest = candidate.build_candidate(ARCHIVE_ID)
    output_dir = candidate.write_candidate(ARCHIVE_ID)
    import wildfire_risk_model as model

    model_data_root = tmp_path / "data" / "wildfire_risk"
    monkeypatch.setattr(model, "DATA_ROOT", model_data_root)
    candidate_as_fake_gold = model_data_root / ARCHIVE_ID
    candidate_as_fake_gold.mkdir()
    (candidate_as_fake_gold / "manifest.json").write_text(
        (output_dir / "manifest.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (candidate_as_fake_gold / "quality_report.json").write_text("{}", encoding="utf-8")

    with pytest.raises(ValueError, match="gold_run_not_complete"):
        model.read_gold(ARCHIVE_ID)
