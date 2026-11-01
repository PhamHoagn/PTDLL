from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import pytest
import geopandas as gpd
import numpy as np
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin, rowcol
from shapely.geometry import box

import archive_operational_outcomes as outcomes


ARCHIVE_ID = "vintage_test_20250101T1200Z_20250101T0000Z"
ISSUE = "2025-01-01T12:00:00+00:00"
TARGET_END = "2025-01-02T12:00:00+00:00"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
             *, target_end: str = TARGET_END) -> Path:
    root = tmp_path
    archive_root = root / "data" / "wildfire_refresh" / "operational_sources"
    gold_root = root / "data" / "wildfire_risk"
    outcome_root = root / "data" / "wildfire_refresh" / "operational_outcomes"
    archive_dir = archive_root / ARCHIVE_ID
    gold_dir = gold_root / "gold_test"
    archive_dir.mkdir(parents=True)
    (gold_dir / "silver").mkdir(parents=True)

    monkeypatch.setattr(outcomes, "ROOT", root)
    monkeypatch.setattr(outcomes, "ARCHIVE_ROOT", archive_root)
    monkeypatch.setattr(outcomes, "OUTCOME_ROOT", outcome_root)
    monkeypatch.setattr(outcomes, "AVAILABILITY_CHECK_ROOT", outcome_root / "_availability_checks")
    monkeypatch.setattr(outcomes, "dotenv_values", lambda _path: {"FIRMS_MAP_KEY": "local-test-key"})
    availability_body = (
        b"data_id,min_date,max_date\n"
        b"VIIRS_NOAA20_SP,2025-01-01,2025-01-02\n"
    )
    availability_summary = {
        "check_id": "availability_check_fixture",
        "manifest_path": "data/wildfire_refresh/operational_outcomes/_availability_checks/fixture/manifest.json",
        "manifest_sha256": "a" * 64,
        "response_path": "data/wildfire_refresh/operational_outcomes/_availability_checks/fixture/firms_data_availability.csv",
        "response_sha256": hashlib.sha256(availability_body).hexdigest(),
        "response_bytes": len(availability_body),
        "observed_at_utc": "2026-01-01T00:00:00+00:00",
    }
    monkeypatch.setattr(outcomes, "_standard_processing_gate", lambda *_args: {
        "status": "available",
        "product_min_date": "2025-01-01",
        "product_max_date": "2025-01-02",
        "required_first_date": "2025-01-01",
        "required_last_date": "2025-01-02",
        "coverage_scope": "test fixture only; date range is not observation maturity",
        "availability_check": availability_summary,
        "_check_snapshot": {"body": availability_body},
        "writes_or_network_requests_performed": False,
    })

    points_path = gold_dir / "silver" / "era5_daily.parquet"
    pd.DataFrame([
        {"weather_grid_id": "w1", "requested_lat": 13.0, "requested_lon": 107.0},
        {"weather_grid_id": "w2", "requested_lat": 13.1, "requested_lon": 107.1},
    ]).to_parquet(points_path, index=False)
    grid_path = gold_dir / "gold" / "grid_5000m.parquet"
    grid_path.parent.mkdir(parents=True)
    to_grid = Transformer.from_crs("EPSG:4326", "EPSG:6933", always_xy=True)
    x, y = to_grid.transform(107.05, 13.05)
    ix, iy = math.floor(x / 5000), math.floor(y / 5000)
    x2, y2 = to_grid.transform(107.1, 13.1)
    ix2, iy2 = math.floor(x2 / 5000), math.floor(y2 / 5000)
    pd.DataFrame([
        {"grid_id": "g1", "ix": ix, "iy": iy,
         "grid_origin_x_m": 0.0, "grid_origin_y_m": 0.0, "spatial_resolution_m": 5000.0,
         "center_lon": 107.05, "center_lat": 13.05, "forest_fraction": 0.3},
        {"grid_id": "g2", "ix": ix2, "iy": iy2,
         "grid_origin_x_m": 0.0, "grid_origin_y_m": 0.0, "spatial_resolution_m": 5000.0,
         "center_lon": 107.1, "center_lat": 13.1, "forest_fraction": 0.1},
    ]).to_parquet(grid_path, index=False)

    region_path = gold_dir / "silver" / "study_provinces.parquet"
    gpd.GeoDataFrame({"province": ["test"]}, geometry=[box(107, 13, 107.12, 13.12)],
                     crs="EPSG:4326").to_parquet(region_path, index=False)
    tile_path = gold_dir / "bronze" / "worldcover_test.tif"
    tile_path.parent.mkdir(parents=True)
    transform = from_origin(106.9, 13.2, 0.01, 0.01)
    raster = np.full((30, 30), 20, dtype=np.uint8)
    for longitude, latitude, value in (
        (107.05, 13.05, 10), (107.06, 13.06, 20), (107.1, 13.1, 10),
    ):
        raster_row, raster_col = rowcol(transform, longitude, latitude)
        raster[raster_row, raster_col] = value
    with rasterio.open(
        tile_path, "w", driver="GTiff", width=30, height=30, count=1,
        dtype="uint8", crs="EPSG:4326", transform=transform, nodata=0,
    ) as dataset:
        dataset.write(raster, 1)
    sidecar_path = tile_path.with_suffix(".request.json")
    sidecar_path.write_text('{"fixture":true}', encoding="utf-8")
    source_manifest_path = gold_dir / "source_manifest.json"
    source_manifest_path.write_text(json.dumps({
        "run_id": "gold_test",
        "sources": [{
            "source": "ESA WorldCover 2021 v200",
            "files": [{
                "name": tile_path.relative_to(root).as_posix(),
                "sha256": _sha256(tile_path),
                "bytes": tile_path.stat().st_size,
                "request_sidecar": sidecar_path.relative_to(root).as_posix(),
                "request_sidecar_sha256": _sha256(sidecar_path),
            }],
        }],
    }, indent=2), encoding="utf-8")
    gold_manifest_path = gold_dir / "manifest.json"
    gold_manifest_path.write_text(json.dumps({
        "status": "complete",
        "run_id": "gold_test",
        "grid": {"forest_threshold": 0.2},
        "outputs": [
            {"name": points_path.relative_to(root).as_posix(),
             "sha256": _sha256(points_path), "bytes": points_path.stat().st_size},
            {"name": grid_path.relative_to(root).as_posix(),
             "sha256": _sha256(grid_path), "bytes": grid_path.stat().st_size},
            {"name": region_path.relative_to(root).as_posix(),
             "sha256": _sha256(region_path), "bytes": region_path.stat().st_size},
            {"name": source_manifest_path.relative_to(root).as_posix(),
             "sha256": _sha256(source_manifest_path), "bytes": source_manifest_path.stat().st_size},
        ],
    }, indent=2), encoding="utf-8")
    (archive_dir / "manifest.json").write_text(json.dumps({
        "schema_version": 2,
        "archive_id": ARCHIVE_ID,
        "status": "complete",
        "training_ready": False,
        "issue_time_utc": ISSUE,
        "target_end_exclusive_utc": target_end,
        "gold_reference": {
            "gold_run_id": "gold_test",
            "gold_manifest_sha256": _sha256(gold_manifest_path),
            "weather_points_path": points_path.relative_to(root).as_posix(),
            "weather_points_sha256": _sha256(points_path),
            "grid_path": grid_path.relative_to(root).as_posix(),
            "grid_sha256": _sha256(grid_path),
        },
    }, indent=2), encoding="utf-8")
    return archive_dir


def test_plan_is_no_write_and_uses_whole_utc_days(tmp_path, monkeypatch):
    _fixture(tmp_path, monkeypatch)

    plan = outcomes.create_plan(ARCHIVE_ID)

    assert plan["status"] == "dry_run"
    assert plan["writes_or_network_requests_performed"] is False
    assert plan["training_ready"] is False
    assert plan["labels_assigned"] is False
    assert len(plan["requests"]) == 1
    assert plan["requests"][0]["requested_dates"] == ["2025-01-01", "2025-01-02"]
    assert not Path(plan["would_write_to"]).exists()


def test_source_archive_requires_exact_24_hour_target(tmp_path, monkeypatch):
    _fixture(tmp_path, monkeypatch, target_end="2025-01-03T12:00:00+00:00")

    with pytest.raises(ValueError, match="target_interval_invalid"):
        outcomes.create_plan(ARCHIVE_ID)


def test_source_archive_root_must_remain_inside_repository(tmp_path, monkeypatch):
    _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(outcomes, "ARCHIVE_ROOT", tmp_path.parent / "outside_sources")

    with pytest.raises(ValueError, match="archive_root_path_invalid"):
        outcomes.create_plan(ARCHIVE_ID)


def test_response_parser_checks_acquisition_hhmm_and_bbox():
    body = (
        b"latitude,longitude,acq_date,acq_time\n"
        b"13.05,107.05,2025-01-01,1300\n"
    )
    bounds = {"west": 107.0, "east": 108.0, "south": 13.0, "north": 14.0}
    frame, counts, target_rows = outcomes._validate_response(
        body, ["2025-01-01"], bounds,
        datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
        datetime(2025, 1, 2, 12, tzinfo=timezone.utc),
    )
    assert len(frame) == 1
    assert counts == {"2025-01-01": 1}
    assert len(target_rows) == 1
    assert target_rows.iloc[0].acq_datetime_utc == pd.Timestamp("2025-01-01T13:00:00Z")

    invalid_time = body.replace(b",1300\n", b",2360\n")
    with pytest.raises(ValueError, match="acq_time_invalid"):
        outcomes._validate_response(invalid_time, ["2025-01-01"], bounds,
                                    datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
                                    datetime(2025, 1, 2, 12, tzinfo=timezone.utc))

    outside_bbox = body.replace(b"13.05,107.05", b"15.00,107.05")
    with pytest.raises(ValueError, match="outside_bbox"):
        outcomes._validate_response(outside_bbox, ["2025-01-01"], bounds,
                                    datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
                                    datetime(2025, 1, 2, 12, tzinfo=timezone.utc))


def test_execute_archives_mocked_response_without_labels_or_training(tmp_path, monkeypatch):
    _fixture(tmp_path, monkeypatch)
    response = (
        b"latitude,longitude,acq_date,acq_time\n"
        b"13.05,107.05,2025-01-01,1159\n"
        b"13.05,107.05,2025-01-01,1200\n"
        b"13.05,107.05,2025-01-01,1200\n"
        b"13.06,107.06,2025-01-02,1159\n"
        b"13.06,107.06,2025-01-02,1200\n"
        b"13.15,107.15,2025-01-01,1330\n"
        b"13.10,107.10,2025-01-01,1345\n"
    )
    requested_urls = []

    def fake_download(url, **_kwargs):
        requested_urls.append(url)
        return response

    monkeypatch.setattr(outcomes, "bounded_download", fake_download)
    result = outcomes.execute(ARCHIVE_ID)

    assert result["status"] == "complete"
    assert result["target_window_unique_record_count"] == 4
    assert result["target_window_response_row_count"] == 5
    assert result["target_window_duplicate_rows_removed"] == 1
    assert result["target_window_grid_match_count"] == 3
    assert result["target_window_gold_positive_condition_observation_count"] == 1
    assert result["labels_assigned"] is False
    assert result["training_ready"] is False
    assert len(requested_urls) == 1
    assert "local-test-key" in requested_urls[0]
    manifest_path = Path(result["output_dir"]) / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    serialized_manifest = json.dumps(manifest)
    assert "local-test-key" not in serialized_manifest
    assert manifest["label"]["values_written"] is False
    assert manifest["label"]["label_maturity_status"] == "unverified"
    assert manifest["training_ready"] is False
    assert manifest["source"]["raw_response_rows_filtered_to_exact_target_window"] is False
    assert manifest["source"]["derived_target_rows_filtered_to_exact_target_window"] is True
    assert manifest["grid_assignment"]["study_region_membership_verified"] is True
    assert manifest["grid_assignment"]["worldcover_point_class_verified"] is True
    assert manifest["grid_assignment"]["gold_forest_cell_eligibility_verified"] is True
    assert manifest["gold_spatial_verification"]["observations_are_finalized_labels"] is False
    assert manifest["gold_spatial_verification"]["observation_summary"][
        "observation_meets_gold_positive_conditions_count"
    ] == 1
    assert manifest["outcome_deduplication"]["duplicate_rows_removed"] == 1
    assert manifest["outcome_deduplication"]["identity_is_provider_event_id"] is False
    raw_path = Path(result["output_dir"]) / "bronze" / "firms_area_01_2025-01-01.csv"
    assert raw_path.read_bytes() == response
    assert manifest["source"]["responses"][0]["response_sha256"] == _sha256(raw_path)
    target_path = Path(result["output_dir"]) / "silver" / "firms_target_window_detections.csv"
    target_rows = pd.read_csv(target_path)
    assert target_rows.acq_time.tolist() == [1200, 1159, 1330, 1345]
    assert target_rows.grid_id.iloc[:2].notna().all()
    assert pd.isna(target_rows.grid_id.iloc[2])
    assert target_rows.gold_positive_condition_status.tolist() == [
        "observed_positive_condition_met",
        "worldcover_class_not_10",
        "outside_study_region",
        "gold_cell_below_forest_threshold",
    ]
    assert target_rows.observation_meets_gold_positive_conditions.tolist() == [True, False, False, False]


def test_standard_processing_gate_archives_mocked_availability_snapshot(tmp_path, monkeypatch):
    real_gate = outcomes._standard_processing_gate
    _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(outcomes, "_standard_processing_gate", real_gate)
    body = (
        b"data_id,min_date,max_date\n"
        b"VIIRS_NOAA20_SP,2025-01-01,2025-01-02\n"
    )
    requested_urls = []

    def fake_download(url, **_kwargs):
        requested_urls.append(url)
        return body

    monkeypatch.setattr(outcomes, "bounded_download", fake_download)
    gate = outcomes._standard_processing_gate(
        ["2025-01-01", "2025-01-02"], datetime.fromisoformat(TARGET_END),
    )

    assert gate["status"] == "available"
    assert gate["polled"] is True
    assert gate["writes_or_network_requests_performed"] is True
    assert gate["availability_check"]["response_sha256"] == hashlib.sha256(body).hexdigest()
    assert len(requested_urls) == 1
    assert "data_availability/csv/" in requested_urls[0]
    assert (outcomes.AVAILABILITY_CHECK_ROOT / "poll_state.json").is_file()
    assert gate["_check_snapshot"]["body"] == body


def test_failed_csv_validation_keeps_response_hash_and_receipt(tmp_path, monkeypatch):
    _fixture(tmp_path, monkeypatch)
    body = b"not_a_firms_column\nvalue\n"
    monkeypatch.setattr(outcomes, "bounded_download", lambda *_args, **_kwargs: body)

    result = outcomes.execute(ARCHIVE_ID)

    assert result["status"] == "failed"
    assert result["training_ready"] is False
    manifest = json.loads((Path(result["output_dir"]) / "manifest.json").read_text(encoding="utf-8"))
    response_record = manifest["source"]["responses"][0]
    assert response_record["response_schema_valid"] is False
    assert response_record["response_received_at_utc"]
    assert response_record["response_sha256"] == hashlib.sha256(body).hexdigest()
    assert any(
        artifact["sha256"] == hashlib.sha256(body).hexdigest()
        for artifact in manifest["artifacts"]
    )
    assert manifest["training_ready"] is False


def test_worldcover_tile_seam_uses_gold_covers_order_without_sampling_neighbor(
    tmp_path,
):
    first_path = tmp_path / "first_tile.tif"
    second_path = tmp_path / "second_tile.tif"
    for path, west, class_value in (
        (first_path, 0.0, 10),
        (second_path, 1.0, 20),
    ):
        with rasterio.open(
            path, "w", driver="GTiff", width=1, height=1, count=1,
            dtype="uint8", crs="EPSG:4326",
            transform=from_origin(west, 1.0, 1.0, 1.0), nodata=0,
        ) as dataset:
            dataset.write(np.array([[class_value]], dtype=np.uint8), 1)

    frame = pd.DataFrame([{
        "longitude": 1.0,
        "latitude": 0.5,
        "grid_id": "g1",
        "gold_forest_cell_eligible": True,
    }])
    context = {
        "study_region_geometry": box(0.0, 0.0, 2.0, 1.0),
        "worldcover_tiles": [
            {"path": first_path, "bounds_geometry": box(0.0, 0.0, 1.0, 1.0)},
            {"path": second_path, "bounds_geometry": box(1.0, 0.0, 2.0, 1.0)},
        ],
    }

    result, metrics = outcomes._attach_gold_spatial_evidence(frame, context)

    assert metrics["in_study_region_count"] == 1
    assert result.loc[0, "worldcover_point_class_status"] == (
        "pixel_index_outside_selected_tile"
    )
    assert pd.isna(result.loc[0, "worldcover_point_class"])
    assert pd.isna(result.loc[0, "observation_meets_gold_positive_conditions"])


def test_empty_and_nodata_observations_remain_unverified(tmp_path):
    nodata_path = tmp_path / "nodata_tile.tif"
    with rasterio.open(
        nodata_path, "w", driver="GTiff", width=1, height=1, count=1,
        dtype="uint8", crs="EPSG:4326",
        transform=from_origin(0.0, 1.0, 1.0, 1.0), nodata=0,
    ) as dataset:
        dataset.write(np.array([[0]], dtype=np.uint8), 1)
    context = {
        "study_region_geometry": box(0.0, 0.0, 1.0, 1.0),
        "worldcover_tiles": [{
            "path": nodata_path,
            "bounds_geometry": box(0.0, 0.0, 1.0, 1.0),
        }],
    }

    empty_result, empty_metrics = outcomes._attach_gold_spatial_evidence(
        pd.DataFrame(columns=["longitude", "latitude", "grid_id",
                              "gold_forest_cell_eligible"]),
        context,
    )
    nodata_result, _ = outcomes._attach_gold_spatial_evidence(
        pd.DataFrame([{
            "longitude": 0.5,
            "latitude": 0.5,
            "grid_id": "g1",
            "gold_forest_cell_eligible": True,
        }]),
        context,
    )

    assert empty_result.empty
    assert empty_metrics["observation_count"] == 0
    assert nodata_result.loc[0, "worldcover_point_class_status"] == "nodata"
    assert pd.isna(nodata_result.loc[0, "worldcover_point_class"])
    assert pd.isna(nodata_result.loc[0, "observation_meets_gold_positive_conditions"])
