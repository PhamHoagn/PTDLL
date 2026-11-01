"""Archive FIRMS outcome snapshots for a completed forecast vintage.

The default mode is a no-write, no-network plan. ``--execute`` stores immutable
raw CSV responses under ``data/wildfire_refresh/operational_outcomes``. This
step does not assign labels or make a vintage eligible for training.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import re
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from dotenv import dotenv_values
from pyproj import Transformer
from shapely.geometry import Point, box
from shapely.ops import unary_union

import archive_operational_vintages as vintage_collector
from bounded_download import download as bounded_download


UTC = timezone.utc
ROOT = Path(__file__).resolve().parent
ARCHIVE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_sources"
OUTCOME_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_outcomes"
AVAILABILITY_CHECK_ROOT = OUTCOME_ROOT / "_availability_checks"
FIRMS_PRODUCT = "VIIRS_NOAA20_SP"
FIRMS_ENDPOINT_TEMPLATE = (
    "https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/"
    "VIIRS_NOAA20_SP/[WEST,SOUTH,EAST,NORTH]/[1-5]/[START_DATE]"
)
REQUIRED_COLUMNS = {"latitude", "longitude", "acq_date", "acq_time"}
WORLDCOVER_TREE_CLASS = 10
WORLDCOVER_CLASSES = {10, 20, 30, 40, 50, 60, 70, 80, 90, 95, 100}
FIRST_STANDARD_PROCESSING_CHECK_DAYS = 60
STANDARD_PROCESSING_RECHECK_DAYS = 14
AVAILABILITY_FAILURE_RETRY_HOURS = 24


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", value
    ):
        raise ValueError(f"{field}_invalid")
    return value


def _parse_utc(value: Any, field: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.astimezone(UTC)


def _sha256_bytes(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _fingerprint(parameters: dict[str, Any]) -> str:
    payload = json.dumps(
        {"endpoint": FIRMS_ENDPOINT_TEMPLATE, "parameters": parameters},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    return _sha256_bytes(payload)


def _read_json(path: Path, code: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _resolve_repo_file(value: Any, code: str) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{code}_path_missing")
    root = ROOT.resolve()
    path = (root / Path(value)).resolve()
    if not path.is_relative_to(root) or path == root or not path.is_file():
        raise ValueError(f"{code}_path_invalid")
    return path


def _resolve_outcome_dir(archive_id: str, snapshot_id: str) -> Path:
    archive_id = _safe_id(archive_id, "archive_id")
    snapshot_id = _safe_id(snapshot_id, "snapshot_id")
    repo = ROOT.resolve()
    outcome_root = OUTCOME_ROOT.resolve()
    if not outcome_root.is_relative_to(repo) or outcome_root == repo:
        raise ValueError("outcome_root_path_invalid")
    archive_dir = (outcome_root / archive_id).resolve()
    if not archive_dir.is_relative_to(outcome_root) or archive_dir == outcome_root:
        raise ValueError("outcome_archive_path_invalid")
    output_dir = (archive_dir / snapshot_id).resolve()
    if not output_dir.is_relative_to(archive_dir) or output_dir == archive_dir:
        raise ValueError("outcome_output_path_invalid")
    return output_dir


def _gold_output_entry(gold_manifest: dict[str, Any], path: Path, code: str) -> dict[str, Any]:
    outputs = gold_manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("gold_manifest_output_inventory_missing")
    expected = path.relative_to(ROOT.resolve()).as_posix().casefold()
    matches = [item for item in outputs if isinstance(item, dict)
               and isinstance(item.get("name"), str)
               and item["name"].replace("\\", "/").casefold() == expected]
    if len(matches) != 1:
        raise ValueError(f"{code}_not_in_gold_manifest")
    item = matches[0]
    if item.get("bytes") != path.stat().st_size or item.get("sha256") != _sha256_file(path):
        raise ValueError(f"{code}_gold_manifest_integrity_mismatch")
    return item


def _gold_output_path_by_suffix(gold_manifest: dict[str, Any], suffix: str,
                                code: str) -> Path:
    outputs = gold_manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("gold_manifest_output_inventory_missing")
    normalized_suffix = suffix.replace("\\", "/").casefold()
    matches = [item["name"] for item in outputs if isinstance(item, dict)
               and isinstance(item.get("name"), str)
               and item["name"].replace("\\", "/").casefold().endswith(normalized_suffix)]
    if len(matches) != 1:
        raise ValueError(f"{code}_not_unique_in_gold_manifest")
    return _resolve_repo_file(matches[0], code)


def _load_gold_spatial_context(gold_manifest: dict[str, Any], gold_run_id: str
                               ) -> dict[str, Any]:
    region_path = _gold_output_path_by_suffix(
        gold_manifest, "silver/study_provinces.parquet", "gold_study_region"
    )
    _gold_output_entry(gold_manifest, region_path, "gold_study_region")
    try:
        regions = gpd.read_parquet(region_path)
        if regions.empty or regions.geometry.isna().any() or regions.crs is None:
            raise ValueError("gold_study_region_geometry_or_crs_missing")
        if regions.crs.to_epsg() != 4326:
            regions = regions.to_crs("EPSG:4326")
        region_geometry = unary_union(regions.geometry.array)
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("gold_study_region_invalid") from error
    if region_geometry.is_empty or not region_geometry.is_valid:
        raise ValueError("gold_study_region_geometry_invalid")

    source_manifest_path = _gold_output_path_by_suffix(
        gold_manifest, "source_manifest.json", "gold_source_manifest"
    )
    source_manifest_entry = _gold_output_entry(
        gold_manifest, source_manifest_path, "gold_source_manifest"
    )
    source_manifest = _read_json(source_manifest_path, "gold_source_manifest_invalid")
    if source_manifest.get("run_id") != gold_run_id:
        raise ValueError("gold_source_manifest_run_id_mismatch")
    source_records = source_manifest.get("sources")
    if not isinstance(source_records, list):
        raise ValueError("gold_source_manifest_sources_missing")
    worldcover_records = [item for item in source_records if isinstance(item, dict)
                          and item.get("source") == "ESA WorldCover 2021 v200"]
    if len(worldcover_records) != 1:
        raise ValueError("gold_worldcover_source_not_unique")
    tile_records = worldcover_records[0].get("files")
    if not isinstance(tile_records, list) or not tile_records:
        raise ValueError("gold_worldcover_tile_inventory_missing")

    tiles: list[dict[str, Any]] = []
    for item in tile_records:
        if not isinstance(item, dict):
            raise ValueError("gold_worldcover_tile_record_invalid")
        tile_path = _resolve_repo_file(item.get("name"), "gold_worldcover_tile")
        expected_bytes = item.get("bytes")
        expected_sha = item.get("sha256")
        if (not isinstance(expected_bytes, int) or expected_bytes != tile_path.stat().st_size
                or not isinstance(expected_sha, str) or _sha256_file(tile_path) != expected_sha):
            raise ValueError("gold_worldcover_tile_integrity_mismatch")
        sidecar_value = item.get("request_sidecar")
        sidecar_sha = item.get("request_sidecar_sha256")
        if not isinstance(sidecar_value, str) or not isinstance(sidecar_sha, str):
            raise ValueError("gold_worldcover_request_sidecar_manifest_missing")
        sidecar_path = _resolve_repo_file(sidecar_value, "gold_worldcover_request_sidecar")
        if _sha256_file(sidecar_path) != sidecar_sha:
            raise ValueError("gold_worldcover_request_sidecar_integrity_mismatch")
        try:
            with rasterio.open(tile_path) as dataset:
                if dataset.crs is None or dataset.crs.to_epsg() != 4326 or dataset.count < 1:
                    raise ValueError("gold_worldcover_tile_crs_or_band_invalid")
                bounds = dataset.bounds
        except (OSError, rasterio.errors.RasterioError) as error:
            raise ValueError("gold_worldcover_tile_unreadable") from error
        tiles.append({
            "path": tile_path,
            "sha256": expected_sha,
            "bounds": (bounds.left, bounds.bottom, bounds.right, bounds.top),
            "bounds_geometry": box(
                bounds.left, bounds.bottom, bounds.right, bounds.top
            ),
            "nodata": item.get("nodata"),
        })

    grid_contract = gold_manifest.get("grid")
    if not isinstance(grid_contract, dict):
        raise ValueError("gold_grid_contract_missing")
    try:
        forest_threshold = float(grid_contract["forest_threshold"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("gold_grid_forest_threshold_invalid") from error
    if not math.isfinite(forest_threshold) or not 0 <= forest_threshold <= 1:
        raise ValueError("gold_grid_forest_threshold_invalid")

    return {
        "study_region_geometry": region_geometry,
        "study_region_path": region_path,
        "study_region_sha256": _sha256_file(region_path),
        "source_manifest_path": source_manifest_path,
        "source_manifest_sha256": source_manifest_entry["sha256"],
        "worldcover_tiles": tiles,
        "forest_threshold": forest_threshold,
        "worldcover_tree_class": WORLDCOVER_TREE_CLASS,
    }


def _load_source_archive(archive_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
    archive_id = _safe_id(archive_id, "archive_id")
    repo = ROOT.resolve()
    root = ARCHIVE_ROOT.resolve()
    if not root.is_relative_to(repo) or root == repo:
        raise ValueError("operational_archive_root_path_invalid")
    archive_dir = (root / archive_id).resolve()
    if not archive_dir.is_relative_to(root) or not archive_dir.is_dir():
        raise FileNotFoundError("operational_archive_not_found")
    manifest_path = (archive_dir / "manifest.json").resolve()
    if not manifest_path.is_relative_to(archive_dir) or not manifest_path.is_file():
        raise ValueError("operational_archive_manifest_path_invalid")
    manifest = _read_json(manifest_path, "operational_archive_manifest_invalid")
    if (manifest.get("schema_version") != 2 or manifest.get("archive_id") != archive_id
            or manifest.get("status") != "complete"):
        raise ValueError("operational_archive_not_complete")
    if manifest.get("training_ready") is not False:
        raise ValueError("operational_archive_training_state_unexpected")
    issue_time = _parse_utc(manifest.get("issue_time_utc"), "issue_time_utc")
    target_end = _parse_utc(
        manifest.get("target_end_exclusive_utc"), "target_end_exclusive_utc"
    )
    if target_end != issue_time + timedelta(hours=24):
        raise ValueError("operational_archive_target_interval_invalid")

    gold = manifest.get("gold_reference")
    if not isinstance(gold, dict):
        raise ValueError("operational_archive_gold_reference_missing")
    gold_run_id = _safe_id(gold.get("gold_run_id"), "gold_run_id")
    gold_manifest_path = _resolve_repo_file(
        f"data/wildfire_risk/{gold_run_id}/manifest.json", "gold_manifest"
    )
    gold_manifest = _read_json(gold_manifest_path, "gold_manifest_invalid")
    if (gold_manifest.get("status") != "complete"
            or gold_manifest.get("run_id") != gold_run_id
            or _sha256_file(gold_manifest_path) != gold.get("gold_manifest_sha256")):
        raise ValueError("operational_archive_gold_manifest_pin_mismatch")
    points_path = _resolve_repo_file(gold.get("weather_points_path"), "weather_points")
    expected_sha = gold.get("weather_points_sha256")
    if not isinstance(expected_sha, str) or _sha256_file(points_path) != expected_sha:
        raise ValueError("operational_archive_weather_points_hash_mismatch")
    _gold_output_entry(gold_manifest, points_path, "weather_points")
    try:
        points = pd.read_parquet(
            points_path, columns=["weather_grid_id", "requested_lat", "requested_lon"]
        ).drop_duplicates()
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("operational_archive_weather_points_invalid") from error
    if points.empty or points.weather_grid_id.isna().any():
        raise ValueError("operational_archive_weather_points_empty")
    for column, low, high in (("requested_lat", -90, 90), ("requested_lon", -180, 180)):
        points[column] = pd.to_numeric(points[column], errors="coerce")
        if points[column].isna().any() or not points[column].between(low, high).all():
            raise ValueError("operational_archive_weather_coordinates_invalid")

    grid_path = _resolve_repo_file(gold.get("grid_path"), "gold_grid")
    expected_grid_sha = gold.get("grid_sha256")
    if not isinstance(expected_grid_sha, str) or _sha256_file(grid_path) != expected_grid_sha:
        raise ValueError("operational_archive_gold_grid_hash_mismatch")
    _gold_output_entry(gold_manifest, grid_path, "gold_grid")
    try:
        grid = pd.read_parquet(grid_path, columns=[
            "grid_id", "ix", "iy", "grid_origin_x_m", "grid_origin_y_m",
            "spatial_resolution_m", "center_lon", "center_lat", "forest_fraction",
        ])
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("operational_archive_gold_grid_invalid") from error
    if grid.empty or grid.grid_id.isna().any() or grid.grid_id.duplicated().any():
        raise ValueError("operational_archive_gold_grid_empty_or_duplicate")
    for column, low, high in (("center_lat", -90, 90), ("center_lon", -180, 180)):
        grid[column] = pd.to_numeric(grid[column], errors="coerce")
        if grid[column].isna().any() or not grid[column].between(low, high).all():
            raise ValueError("operational_archive_gold_grid_coordinates_invalid")
    for column in ("ix", "iy"):
        grid[column] = pd.to_numeric(grid[column], errors="coerce")
        if grid[column].isna().any() or not grid[column].mod(1).eq(0).all():
            raise ValueError("operational_archive_gold_grid_index_invalid")
        grid[column] = grid[column].astype("int64")
    if grid.duplicated(["ix", "iy"]).any():
        raise ValueError("operational_archive_gold_grid_index_duplicate")
    for column in ("grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m"):
        grid[column] = pd.to_numeric(grid[column], errors="coerce")
        if grid[column].isna().any() or grid[column].nunique() != 1:
            raise ValueError("operational_archive_gold_grid_definition_invalid")
    grid["forest_fraction"] = pd.to_numeric(grid["forest_fraction"], errors="coerce")
    if (grid.forest_fraction.isna().any()
            or not grid.forest_fraction.between(0, 1).all()):
        raise ValueError("operational_archive_gold_grid_forest_fraction_invalid")
    grid_size_m = float(grid.spatial_resolution_m.iloc[0])
    if grid_size_m <= 0:
        raise ValueError("operational_archive_gold_grid_resolution_invalid")
    spatial_context = _load_gold_spatial_context(gold_manifest, gold_run_id)
    grid_info = {
        "grid_crs": "EPSG:6933",
        "grid_origin_x_m": float(grid.grid_origin_x_m.iloc[0]),
        "grid_origin_y_m": float(grid.grid_origin_y_m.iloc[0]),
        "grid_size_m": grid_size_m,
        "grid_lookup": {(int(row.ix), int(row.iy)): str(row.grid_id)
                        for row in grid.itertuples(index=False)},
        "grid_forest_fraction_lookup": {
            (int(row.ix), int(row.iy)): float(row.forest_fraction)
            for row in grid.itertuples(index=False)
        },
        "forest_threshold": spatial_context["forest_threshold"],
    }

    return {
        "archive_id": archive_id,
        "archive_manifest_sha256": _sha256_file(manifest_path),
        "archive_manifest_path": manifest_path.relative_to(ROOT).as_posix(),
        "issue_time": issue_time,
        "target_end": target_end,
        "gold_run_id": gold_run_id,
        "gold_manifest_path": gold_manifest_path.relative_to(ROOT).as_posix(),
        "gold_manifest_sha256": _sha256_file(gold_manifest_path),
        "gold_grid_path": grid_path,
        "gold_grid_sha256": expected_grid_sha,
        "grid": grid,
        "grid_info": grid_info,
        "spatial_context": spatial_context,
    }, manifest


def _bbox_from_grid(grid: pd.DataFrame) -> tuple[str, dict[str, float]]:
    padding = 0.05
    bounds = {
        "west": max(-180.0, math.floor((float(grid.center_lon.min()) - padding) * 1000) / 1000),
        "south": max(-90.0, math.floor((float(grid.center_lat.min()) - padding) * 1000) / 1000),
        "east": min(180.0, math.ceil((float(grid.center_lon.max()) + padding) * 1000) / 1000),
        "north": min(90.0, math.ceil((float(grid.center_lat.max()) + padding) * 1000) / 1000),
    }
    bbox = ",".join(f"{bounds[key]:.3f}" for key in ("west", "south", "east", "north"))
    return bbox, bounds


def _date_batches(issue_time: datetime, target_end: datetime) -> list[dict[str, Any]]:
    first = issue_time.date()
    last = (target_end - timedelta(microseconds=1)).date()
    dates: list[str] = []
    current = first
    while current <= last:
        dates.append(current.isoformat())
        current += timedelta(days=1)
    batches = []
    for index in range(0, len(dates), 5):
        group = dates[index:index + 5]
        batches.append({"start_date": group[0], "days": len(group), "dates": group})
    return batches


def _create_plan(source: dict[str, Any]) -> dict[str, Any]:
    bbox, bounds = _bbox_from_grid(source["grid"])
    batches = _date_batches(source["issue_time"], source["target_end"])
    requests = []
    for batch in batches:
        parameters = {
            "product": FIRMS_PRODUCT,
            "bbox": bbox,
            "start_date": batch["start_date"],
            "days": batch["days"],
        }
        requests.append({**parameters, "requested_dates": batch["dates"],
                         "request_fingerprint": _fingerprint(parameters)})
    env = dotenv_values(ROOT / ".env")
    snapshot_time = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    snapshot_id = f"outcome_snapshot_{snapshot_time}_{uuid.uuid4().hex[:8]}"
    output_dir = _resolve_outcome_dir(source["archive_id"], snapshot_id)
    return {
        "status": "dry_run",
        "archive_id": source["archive_id"],
        "archive_manifest_sha256": source["archive_manifest_sha256"],
        "issue_time_utc": source["issue_time"].isoformat(),
        "target_end_exclusive_utc": source["target_end"].isoformat(),
        "firms_product": FIRMS_PRODUCT,
        "endpoint_template": FIRMS_ENDPOINT_TEMPLATE,
        "bbox": bbox,
        "bbox_bounds": bounds,
        "bbox_source": "hash-verified Gold grid cell centers plus 0.05 degree padding",
        "retrieval_scope": "complete UTC calendar dates intersecting the 24h target window",
        "raw_response_rows_filtered_to_exact_target_window": False,
        "derived_target_rows_filtered_to_exact_target_window": True,
        "requests": requests,
        "standard_processing_gate": {
            "product": FIRMS_PRODUCT,
            "first_check_after_target_end_days": FIRST_STANDARD_PROCESSING_CHECK_DAYS,
            "recheck_every_days": STANDARD_PROCESSING_RECHECK_DAYS,
            "requires_product_date_range_covering_all_requested_utc_dates": True,
            "date_range_is_only_a_retrieval_precondition": True,
            "proves_label_maturity": False,
        },
        "map_key_present_in_dotenv": bool(env.get("FIRMS_MAP_KEY")),
        "would_write_to": str(output_dir),
        "labels_assigned": False,
        "label_maturity_status": "unverified",
        "training_ready": False,
        "writes_or_network_requests_performed": False,
    }


def create_plan(archive_id: str) -> dict[str, Any]:
    source, _ = _load_source_archive(archive_id)
    return _create_plan(source)


def _write_bytes_atomic(path: Path, body: bytes) -> None:
    part = path.with_name(path.name + ".part")
    with part.open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(part, path)


def _write_json_atomic(path: Path, value: dict[str, Any]) -> None:
    part = path.with_name(path.name + f".{uuid.uuid4().hex}.part")
    body = json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    with part.open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(part, path)


def _validate_response(body: bytes, requested_dates: list[str], bounds: dict[str, float],
                       issue_time: datetime, target_end: datetime
                       ) -> tuple[pd.DataFrame, dict[str, int], pd.DataFrame]:
    try:
        frame = pd.read_csv(io.BytesIO(body))
    except (pd.errors.EmptyDataError, UnicodeDecodeError, pd.errors.ParserError) as error:
        raise ValueError("firms_area_csv_invalid") from error
    if not REQUIRED_COLUMNS.issubset(frame.columns):
        raise ValueError("firms_area_csv_schema_missing")
    frame = frame.copy()
    frame["acq_date"] = frame["acq_date"].astype(str)
    if not frame.empty and not set(frame.acq_date).issubset(set(requested_dates)):
        raise ValueError("firms_area_csv_unrequested_date_returned")
    if not frame.empty:
        try:
            frame["latitude"] = pd.to_numeric(frame["latitude"], errors="raise")
            frame["longitude"] = pd.to_numeric(frame["longitude"], errors="raise")
            acquisition_times = pd.to_numeric(frame["acq_time"], errors="raise")
        except (TypeError, ValueError) as error:
            raise ValueError("firms_area_csv_numeric_field_invalid") from error
        if (acquisition_times.isna().any() or not acquisition_times.mod(1).eq(0).all()
                or not acquisition_times.between(0, 2359).all()
                or not acquisition_times.mod(100).lt(60).all()):
            raise ValueError("firms_area_csv_acq_time_invalid")
        if (not frame.latitude.between(bounds["south"], bounds["north"]).all()
                or not frame.longitude.between(bounds["west"], bounds["east"]).all()):
            raise ValueError("firms_area_csv_coordinate_outside_bbox")
        try:
            for value in set(frame.acq_date):
                datetime.strptime(value, "%Y-%m-%d")
        except ValueError as error:
            raise ValueError("firms_area_csv_date_invalid") from error
        frame["acq_time"] = acquisition_times.astype("int64")
        time_text = frame["acq_time"].astype(str).str.zfill(4)
        acquisition_utc = pd.to_datetime(
            frame["acq_date"] + time_text,
            format="%Y-%m-%d%H%M", utc=True, errors="coerce",
        )
        if acquisition_utc.isna().any():
            raise ValueError("firms_area_csv_acq_datetime_invalid")
        frame["acq_datetime_utc"] = acquisition_utc
        in_target = ((acquisition_utc >= pd.Timestamp(issue_time))
                     & (acquisition_utc < pd.Timestamp(target_end)))
        target_rows = frame.loc[in_target].copy()
    else:
        frame["acq_datetime_utc"] = pd.Series(dtype="datetime64[ns, UTC]")
        target_rows = frame.copy()
    counts = {day: int(frame.acq_date.eq(day).sum()) for day in requested_dates}
    return frame, counts, target_rows


def _attach_grid_cell_ids(frame: pd.DataFrame, grid_info: dict[str, Any]) -> pd.DataFrame:
    result = frame.copy()
    result["grid_id"] = pd.Series(pd.NA, index=result.index, dtype="string")
    result["grid_assignment_status"] = pd.Series(
        "no_gold_cell_index_match", index=result.index, dtype="string"
    )
    result["grid_forest_fraction"] = pd.Series(pd.NA, index=result.index, dtype="Float64")
    result["gold_forest_cell_eligible"] = pd.Series(
        pd.NA, index=result.index, dtype="boolean"
    )
    if result.empty:
        return result
    transform = Transformer.from_crs("EPSG:4326", grid_info["grid_crs"], always_xy=True)
    assigned_ids: list[str | None] = []
    statuses: list[str] = []
    forest_fractions: list[float | None] = []
    for row in result.itertuples(index=False):
        x, y = transform.transform(float(row.longitude), float(row.latitude))
        ix = math.floor((x - grid_info["grid_origin_x_m"]) / grid_info["grid_size_m"])
        iy = math.floor((y - grid_info["grid_origin_y_m"]) / grid_info["grid_size_m"])
        index = (ix, iy)
        grid_id = grid_info["grid_lookup"].get(index)
        forest_fraction = grid_info["grid_forest_fraction_lookup"].get(index)
        assigned_ids.append(grid_id)
        forest_fractions.append(forest_fraction)
        statuses.append(
            "grid_cell_index_match"
            if grid_id is not None else "outside_gold_grid_index"
        )
    result["grid_id"] = pd.Series(assigned_ids, index=result.index, dtype="string")
    result["grid_assignment_status"] = pd.Series(statuses, index=result.index, dtype="string")
    result["grid_forest_fraction"] = pd.Series(
        forest_fractions, index=result.index, dtype="Float64"
    )
    result["gold_forest_cell_eligible"] = pd.Series(
        [None if value is None else value >= grid_info["forest_threshold"]
         for value in forest_fractions],
        index=result.index, dtype="boolean",
    )
    return result


def _attach_gold_spatial_evidence(frame: pd.DataFrame,
                                  spatial_context: dict[str, Any]
                                  ) -> tuple[pd.DataFrame, dict[str, Any]]:
    result = frame.copy()
    result["study_region_membership"] = pd.Series(
        "unverified", index=result.index, dtype="string"
    )
    result["study_region_membership_verified"] = False
    result["worldcover_point_class"] = pd.Series(
        pd.NA, index=result.index, dtype="Int64"
    )
    result["worldcover_point_class_status"] = pd.Series(
        "not_sampled", index=result.index, dtype="string"
    )
    result["worldcover_point_class_verified"] = False
    result["worldcover_tree_cover_point"] = pd.Series(
        pd.NA, index=result.index, dtype="boolean"
    )
    result["gold_positive_condition_status"] = pd.Series(
        "unverified", index=result.index, dtype="string"
    )
    result["observation_meets_gold_positive_conditions"] = pd.Series(
        pd.NA, index=result.index, dtype="boolean"
    )
    if result.empty:
        return result, {
            "observation_count": 0,
            "in_study_region_count": 0,
            "outside_study_region_count": 0,
            "worldcover_class_sampled_count": 0,
            "in_region_worldcover_unverified_count": 0,
            "worldcover_class_10_count": 0,
            "gold_cell_forest_eligible_count": 0,
            "observation_meets_gold_positive_conditions_count": 0,
            "worldcover_class_status_counts": {},
            "gold_positive_condition_status_counts": {},
        }

    geometry = spatial_context["study_region_geometry"]
    rows_by_tile: dict[Path, list[tuple[Any, float, float]]] = {}
    for index, row in result.iterrows():
        longitude, latitude = float(row.longitude), float(row.latitude)
        inside_region = geometry.covers(Point(longitude, latitude))
        result.at[index, "study_region_membership"] = (
            "inside_study_region" if inside_region else "outside_study_region"
        )
        result.at[index, "study_region_membership_verified"] = True
        if not inside_region:
            result.at[index, "worldcover_point_class_status"] = (
                "outside_study_region_not_sampled"
            )
            continue
        tile_path = None
        for tile in spatial_context["worldcover_tiles"]:
            if tile["bounds_geometry"].covers(Point(longitude, latitude)):
                tile_path = tile["path"]
                break
        if tile_path is None:
            result.at[index, "worldcover_point_class_status"] = "no_covering_tile"
        else:
            rows_by_tile.setdefault(tile_path, []).append((index, longitude, latitude))

    for tile_path, rows in rows_by_tile.items():
        with rasterio.open(tile_path) as dataset:
            rows_in_tile: list[tuple[Any, float, float]] = []
            for index, longitude, latitude in rows:
                pixel_row, pixel_col = dataset.index(longitude, latitude)
                if not (0 <= pixel_row < dataset.height and 0 <= pixel_col < dataset.width):
                    result.at[index, "worldcover_point_class_status"] = (
                        "pixel_index_outside_selected_tile"
                    )
                    continue
                rows_in_tile.append((index, longitude, latitude))
            for (index, _longitude, _latitude), sample in zip(
                rows_in_tile,
                dataset.sample([(lon, lat) for _, lon, lat in rows_in_tile],
                               indexes=1, masked=True),
            ):
                value = sample[0]
                if np.ma.is_masked(value):
                    result.at[index, "worldcover_point_class_status"] = "nodata"
                    continue
                class_value = int(value)
                if dataset.nodata is not None and class_value == dataset.nodata:
                    result.at[index, "worldcover_point_class_status"] = "nodata"
                    continue
                if class_value == 0:
                    result.at[index, "worldcover_point_class_status"] = "nodata"
                    continue
                if class_value not in WORLDCOVER_CLASSES:
                    result.at[index, "worldcover_point_class_status"] = (
                        "class_outside_worldcover_catalog"
                    )
                    continue
                result.at[index, "worldcover_point_class"] = class_value
                result.at[index, "worldcover_point_class_status"] = "verified"
                result.at[index, "worldcover_point_class_verified"] = True
                result.at[index, "worldcover_tree_cover_point"] = (
                    class_value == WORLDCOVER_TREE_CLASS
                )

    for index, row in result.iterrows():
        if row["study_region_membership"] == "outside_study_region":
            result.at[index, "gold_positive_condition_status"] = "outside_study_region"
            result.at[index, "observation_meets_gold_positive_conditions"] = False
        elif row["worldcover_point_class_status"] != "verified":
            result.at[index, "gold_positive_condition_status"] = (
                f"worldcover_{row['worldcover_point_class_status']}"
            )
        elif int(row["worldcover_point_class"]) != WORLDCOVER_TREE_CLASS:
            result.at[index, "gold_positive_condition_status"] = "worldcover_class_not_10"
            result.at[index, "observation_meets_gold_positive_conditions"] = False
        elif pd.isna(row["grid_id"]):
            result.at[index, "gold_positive_condition_status"] = "no_gold_grid_cell"
            result.at[index, "observation_meets_gold_positive_conditions"] = False
        elif pd.isna(row["gold_forest_cell_eligible"]):
            result.at[index, "gold_positive_condition_status"] = "gold_cell_eligibility_unverified"
        elif not bool(row["gold_forest_cell_eligible"]):
            result.at[index, "gold_positive_condition_status"] = (
                "gold_cell_below_forest_threshold"
            )
            result.at[index, "observation_meets_gold_positive_conditions"] = False
        else:
            result.at[index, "gold_positive_condition_status"] = (
                "observed_positive_condition_met"
            )
            result.at[index, "observation_meets_gold_positive_conditions"] = True

    inside_count = int(result.study_region_membership.eq("inside_study_region").sum())
    class_status_counts = {
        str(key): int(value)
        for key, value in result.worldcover_point_class_status.value_counts(dropna=False).items()
    }
    condition_status_counts = {
        str(key): int(value)
        for key, value in result.gold_positive_condition_status.value_counts(dropna=False).items()
    }
    metrics = {
        "observation_count": len(result),
        "in_study_region_count": inside_count,
        "outside_study_region_count": int(
            result.study_region_membership.eq("outside_study_region").sum()
        ),
        "worldcover_class_sampled_count": int(
            result.worldcover_point_class_verified.sum()
        ),
        "in_region_worldcover_unverified_count": int(
            (result.study_region_membership.eq("inside_study_region")
             & ~result.worldcover_point_class_verified).sum()
        ),
        "worldcover_class_10_count": int(
            result.worldcover_point_class.eq(WORLDCOVER_TREE_CLASS).sum()
        ),
        "gold_cell_forest_eligible_count": int(
            result.gold_forest_cell_eligible.eq(True).sum()
        ),
        "observation_meets_gold_positive_conditions_count": int(
            result.observation_meets_gold_positive_conditions.eq(True).sum()
        ),
        "worldcover_class_status_counts": class_status_counts,
        "gold_positive_condition_status_counts": condition_status_counts,
    }
    return result, metrics


def _load_latest_availability_check() -> dict[str, Any] | None:
    root = AVAILABILITY_CHECK_ROOT.resolve()
    if not root.is_relative_to(ROOT.resolve()) or root == ROOT.resolve() or not root.is_dir():
        return None
    valid: list[dict[str, Any]] = []
    for check_dir in root.iterdir():
        if not check_dir.is_dir():
            continue
        try:
            check_dir = check_dir.resolve()
            if not check_dir.is_relative_to(root) or check_dir == root:
                continue
            manifest_path = (check_dir / "manifest.json").resolve()
            if (not manifest_path.is_relative_to(check_dir)
                    or manifest_path == check_dir or not manifest_path.is_file()):
                continue
            manifest = _read_json(manifest_path, "firms_availability_manifest_invalid")
            artifact = manifest.get("artifact")
            if (manifest.get("status") != "complete"
                    or manifest.get("product") != FIRMS_PRODUCT
                    or not isinstance(artifact, dict)):
                continue
            relative_path = artifact.get("path")
            if not isinstance(relative_path, str):
                continue
            response_path = (check_dir / relative_path).resolve()
            if (not response_path.is_relative_to(check_dir)
                    or response_path == check_dir or not response_path.is_file()):
                continue
            body = response_path.read_bytes()
            if (_sha256_bytes(body) != artifact.get("sha256")
                    or len(body) != artifact.get("bytes")):
                continue
            observed_at = _parse_utc(
                manifest.get("observed_at_utc"), "firms_availability_observed_at_utc"
            )
            datasets = vintage_collector.parse_availability(body)
            if datasets != manifest.get("datasets"):
                continue
            valid.append({
                "check_id": manifest.get("check_id"),
                "manifest": manifest,
                "manifest_path": manifest_path,
                "manifest_sha256": _sha256_file(manifest_path),
                "response_path": response_path,
                "body": body,
                "observed_at": observed_at,
            })
        except (OSError, ValueError, TypeError, json.JSONDecodeError, UnicodeError):
            continue
    if not valid:
        return None
    return max(valid, key=lambda item: item["observed_at"])


def _save_availability_check(body: bytes, observed_at: datetime) -> dict[str, Any]:
    datasets = vintage_collector.parse_availability(body)
    root = AVAILABILITY_CHECK_ROOT.resolve()
    if not root.is_relative_to(ROOT.resolve()) or root == ROOT.resolve():
        raise ValueError("firms_availability_check_root_invalid")
    root.mkdir(parents=True, exist_ok=True)
    check_id = "availability_check_" + observed_at.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    check_dir = (root / check_id).resolve()
    if not check_dir.is_relative_to(root) or check_dir == root:
        raise ValueError("firms_availability_check_path_invalid")
    check_dir.mkdir(exist_ok=False)
    response_path = check_dir / "firms_data_availability.csv"
    _write_bytes_atomic(response_path, body)
    response_record = {
        "path": response_path.name,
        "sha256": _sha256_bytes(body),
        "bytes": len(body),
    }
    manifest = {
        "schema_version": 1,
        "check_id": check_id,
        "status": "complete",
        "provider": "NASA FIRMS",
        "product": FIRMS_PRODUCT,
        "endpoint_template": vintage_collector.FIRMS_AVAILABILITY_TEMPLATE,
        "request_fingerprint": _fingerprint({"product": FIRMS_PRODUCT, "scope": "all"}),
        "observed_at_utc": observed_at.isoformat(),
        "datasets": datasets,
        "artifact": response_record,
        "training_ready": False,
    }
    manifest_path = check_dir / "manifest.json"
    _write_json_atomic(manifest_path, manifest)
    return {
        "check_id": check_id,
        "manifest": manifest,
        "manifest_path": manifest_path,
        "manifest_sha256": _sha256_file(manifest_path),
        "response_path": response_path,
        "body": body,
        "observed_at": observed_at,
    }


def _availability_poll_state() -> dict[str, Any] | None:
    state_path = AVAILABILITY_CHECK_ROOT / "poll_state.json"
    try:
        state = _read_json(state_path, "firms_availability_poll_state_invalid")
        _parse_utc(state.get("next_attempt_at_utc"), "firms_availability_next_attempt_at_utc")
        if state.get("status") not in {"attempting", "failed", "complete"}:
            return None
        return state
    except (OSError, ValueError, TypeError, json.JSONDecodeError, UnicodeError):
        return None


def _write_availability_poll_state(
    status: str, attempted_at: datetime, next_attempt_at: datetime,
    *, check_id: str | None = None,
) -> None:
    root = AVAILABILITY_CHECK_ROOT.resolve()
    if not root.is_relative_to(ROOT.resolve()) or root == ROOT.resolve():
        raise ValueError("firms_availability_check_root_invalid")
    root.mkdir(parents=True, exist_ok=True)
    state: dict[str, Any] = {
        "schema_version": 1,
        "status": status,
        "last_attempt_at_utc": attempted_at.isoformat(),
        "next_attempt_at_utc": next_attempt_at.isoformat(),
        "training_ready": False,
    }
    if check_id:
        state["latest_check_id"] = check_id
    _write_json_atomic(root / "poll_state.json", state)


@contextmanager
def _availability_poll_lock() -> Iterator[None]:
    root = AVAILABILITY_CHECK_ROOT.resolve()
    if not root.is_relative_to(ROOT.resolve()) or root == ROOT.resolve():
        raise ValueError("firms_availability_check_root_invalid")
    root.mkdir(parents=True, exist_ok=True)
    stream = (root / ".availability-poll.lock").open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            if os.fstat(stream.fileno()).st_size == 0:
                stream.write(b"\0")
                stream.flush()
            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as error:
                raise RuntimeError("firms_availability_poll_already_running") from error
        else:
            import fcntl

            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                raise RuntimeError("firms_availability_poll_already_running") from error
        yield
    finally:
        try:
            if os.name == "nt":
                import msvcrt

                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        stream.close()


def _fetch_availability_check() -> dict[str, Any]:
    attempted_at = datetime.now(UTC)
    failure_retry_at = attempted_at + timedelta(hours=AVAILABILITY_FAILURE_RETRY_HOURS)
    _write_availability_poll_state("attempting", attempted_at, failure_retry_at)
    try:
        map_key = _firms_map_key()
        url = (
            "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/"
            f"{map_key}/all"
        )
        body = bounded_download(url, seconds=60, attempts=2)
        observed_at = datetime.now(UTC)
        vintage_collector.parse_availability(body)
        check = _save_availability_check(body, observed_at)
        _write_availability_poll_state(
            "complete", attempted_at,
            observed_at + timedelta(days=STANDARD_PROCESSING_RECHECK_DAYS),
            check_id=check["check_id"],
        )
        return check
    except Exception as error:
        try:
            _write_availability_poll_state("failed", attempted_at, failure_retry_at)
        except Exception:
            pass
        # Do not propagate an HTTP exception that might contain the key-bearing URL.
        if isinstance(error, ValueError) and str(error) == "firms_map_key_missing_or_invalid":
            raise
        raise RuntimeError("firms_availability_request_or_archive_failed") from error


def _firms_map_key() -> str:
    env = dotenv_values(ROOT / ".env")
    map_key = env.get("FIRMS_MAP_KEY")
    if not map_key or any(char in str(map_key) for char in "\r\n/"):
        raise ValueError("firms_map_key_missing_or_invalid")
    return str(map_key)


def _availability_poll_due(target_end: datetime) -> bool:
    now = datetime.now(UTC)
    latest = _load_latest_availability_check()
    poll_state = _availability_poll_state()
    retry_after = (
        _parse_utc(poll_state.get("next_attempt_at_utc"), "firms_availability_next_attempt_at_utc")
        if poll_state else None
    )
    if latest is None:
        due_at = target_end + timedelta(days=FIRST_STANDARD_PROCESSING_CHECK_DAYS)
    else:
        due_at = latest["observed_at"] + timedelta(days=STANDARD_PROCESSING_RECHECK_DAYS)
    return now >= due_at and (retry_after is None or now >= retry_after)


def _standard_processing_gate_unlocked(
    required_dates: list[str], target_end: datetime,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    review_after = target_end + timedelta(days=150)
    latest = _load_latest_availability_check()
    poll_state = _availability_poll_state()
    retry_after = (
        _parse_utc(poll_state.get("next_attempt_at_utc"), "firms_availability_next_attempt_at_utc")
        if poll_state else None
    )
    if latest is None:
        first_check_at = target_end + timedelta(days=FIRST_STANDARD_PROCESSING_CHECK_DAYS)
        if now < first_check_at:
            return {
                "status": "waiting_for_standard_processing",
                "reason": "initial_standard_processing_wait",
                "next_poll_at_utc": first_check_at.isoformat(),
                "provider_lag_review_after_utc": review_after.isoformat(),
                "provider_lag_review_due": now >= review_after,
                "writes_or_network_requests_performed": False,
            }
        if retry_after is not None and now < retry_after:
            return {
                "status": "waiting_for_standard_processing",
                "reason": "availability_poll_retry_backoff",
                "next_poll_at_utc": retry_after.isoformat(),
                "provider_lag_review_after_utc": review_after.isoformat(),
                "provider_lag_review_due": now >= review_after,
                "writes_or_network_requests_performed": False,
            }
        latest = _fetch_availability_check()
        polled = True
    else:
        next_poll_at = latest["observed_at"] + timedelta(days=STANDARD_PROCESSING_RECHECK_DAYS)
        if now < next_poll_at:
            polled = False
        else:
            if retry_after is not None and now < retry_after:
                return {
                    "status": "waiting_for_standard_processing",
                    "reason": "availability_poll_retry_backoff",
                    "next_poll_at_utc": retry_after.isoformat(),
                    "provider_lag_review_after_utc": review_after.isoformat(),
                    "provider_lag_review_due": now >= review_after,
                    "availability_check": {
                        "check_id": latest["check_id"],
                        "observed_at_utc": latest["observed_at"].isoformat(),
                        "response_sha256": latest["manifest"].get("artifact", {}).get("sha256"),
                    },
                    "writes_or_network_requests_performed": False,
                }
            latest = _fetch_availability_check()
            polled = True

    datasets = latest["manifest"].get("datasets", [])
    product_rows = [row for row in datasets if isinstance(row, dict)
                    and row.get("data_id") == FIRMS_PRODUCT]
    product = product_rows[0] if len(product_rows) == 1 else None
    min_date = product.get("min_date") if product else ""
    max_date = product.get("max_date") if product else ""
    required_first = min(required_dates)
    required_last = max(required_dates)
    covers_dates = bool(
        min_date and max_date
        and min_date <= required_first and max_date >= required_last
    )
    next_poll_at = latest["observed_at"] + timedelta(days=STANDARD_PROCESSING_RECHECK_DAYS)
    artifact = latest["manifest"].get("artifact", {})
    availability_summary = {
        "check_id": latest["check_id"],
        "manifest_path": latest["manifest_path"].relative_to(ROOT).as_posix(),
        "manifest_sha256": latest["manifest_sha256"],
        "response_path": latest["response_path"].relative_to(ROOT).as_posix(),
        "response_sha256": artifact.get("sha256"),
        "response_bytes": artifact.get("bytes"),
        "observed_at_utc": latest["observed_at"].isoformat(),
    }
    return {
        "status": "available" if covers_dates else "waiting_for_standard_processing",
        "reason": "product_date_range_covers_target" if covers_dates
                  else "product_date_range_does_not_cover_target",
        "product_min_date": min_date or None,
        "product_max_date": max_date or None,
        "required_first_date": required_first,
        "required_last_date": required_last,
        "date_range_covers_target": covers_dates,
        "provider_lag_review_after_utc": review_after.isoformat(),
        "provider_lag_review_due": now >= review_after and not covers_dates,
        "availability_check": availability_summary,
        "_check_snapshot": latest,
        "next_poll_at_utc": next_poll_at.isoformat(),
        "polled": polled,
        "writes_or_network_requests_performed": polled,
        "coverage_scope": (
            "product-wide date-range availability is only a retrieval precondition; "
            "it does not establish complete observations or label maturity"
        ),
    }


def _standard_processing_gate(
    required_dates: list[str], target_end: datetime,
) -> dict[str, Any]:
    if _availability_poll_due(target_end):
        try:
            with _availability_poll_lock():
                return _standard_processing_gate_unlocked(required_dates, target_end)
        except RuntimeError as error:
            if str(error) != "firms_availability_poll_already_running":
                raise
            now = datetime.now(UTC)
            return {
                "status": "waiting_for_standard_processing",
                "reason": "availability_poll_already_running",
                "next_poll_at_utc": (now + timedelta(minutes=10)).isoformat(),
                "writes_or_network_requests_performed": False,
            }
    return _standard_processing_gate_unlocked(required_dates, target_end)


def execute(archive_id: str) -> dict[str, Any]:
    source, _ = _load_source_archive(archive_id)
    plan = _create_plan(source)
    if datetime.now(UTC) < source["target_end"]:
        raise ValueError("outcome_window_not_finished")
    required_dates = sorted({
        requested_date
        for request in plan["requests"]
        for requested_date in request["requested_dates"]
    })
    availability_gate = _standard_processing_gate(required_dates, source["target_end"])
    check_snapshot = availability_gate.pop("_check_snapshot", None)
    if availability_gate["status"] != "available":
        return {
            "status": "waiting_for_standard_processing",
            "archive_id": source["archive_id"],
            "required_dates": required_dates,
            "availability": availability_gate,
            "labels_assigned": False,
            "training_ready": False,
            "writes_or_network_requests_performed": availability_gate.get(
                "writes_or_network_requests_performed", False
            ),
        }
    if not isinstance(check_snapshot, dict):
        raise RuntimeError("firms_availability_check_missing_after_gate")
    availability = availability_gate["availability_check"]
    map_key = _firms_map_key()

    bbox = plan["bbox"]
    bounds = plan["bbox_bounds"]
    output_dir = _resolve_outcome_dir(source["archive_id"], Path(plan["would_write_to"]).name)
    parent = output_dir.parent
    parent.mkdir(parents=True, exist_ok=True)
    output_dir = _resolve_outcome_dir(source["archive_id"], output_dir.name)
    output_dir.mkdir(exist_ok=False)
    (output_dir / "bronze").mkdir()
    (output_dir / "silver").mkdir()
    availability_artifact_path = output_dir / "bronze" / "firms_data_availability.csv"
    availability_record = {
        **availability,
        "source_response_path": availability["response_path"],
        "response_path": availability_artifact_path.relative_to(ROOT).as_posix(),
    }
    target_detections: list[pd.DataFrame] = []
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "snapshot_id": output_dir.name,
        "status": "running",
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_forecast_vintage": {
            "archive_id": source["archive_id"],
            "manifest_path": source["archive_manifest_path"],
            "manifest_sha256": source["archive_manifest_sha256"],
            "issue_time_utc": source["issue_time"].isoformat(),
            "target_end_exclusive_utc": source["target_end"].isoformat(),
            "gold_run_id": source["gold_run_id"],
            "gold_manifest_path": source["gold_manifest_path"],
            "gold_manifest_sha256": source["gold_manifest_sha256"],
            "gold_grid_path": source["gold_grid_path"].relative_to(ROOT).as_posix(),
            "gold_grid_sha256": source["gold_grid_sha256"],
            "gold_study_region_path": source["spatial_context"]["study_region_path"].relative_to(ROOT).as_posix(),
            "gold_study_region_sha256": source["spatial_context"]["study_region_sha256"],
            "gold_source_manifest_path": source["spatial_context"]["source_manifest_path"].relative_to(ROOT).as_posix(),
            "gold_source_manifest_sha256": source["spatial_context"]["source_manifest_sha256"],
        },
        "source": {
            "provider": "NASA FIRMS",
            "product": FIRMS_PRODUCT,
            "endpoint_template": FIRMS_ENDPOINT_TEMPLATE,
            "bbox": bbox,
            "bbox_source": plan["bbox_source"],
            "retrieval_scope": plan["retrieval_scope"],
            "raw_response_rows_filtered_to_exact_target_window": False,
            "derived_target_rows_filtered_to_exact_target_window": True,
            "responses": [],
        },
        "standard_processing_availability": {
            **availability_record,
            "product": FIRMS_PRODUCT,
            "product_min_date": availability_gate["product_min_date"],
            "product_max_date": availability_gate["product_max_date"],
            "required_first_date": availability_gate["required_first_date"],
            "required_last_date": availability_gate["required_last_date"],
            "date_range_covers_target": True,
            "coverage_scope": availability_gate["coverage_scope"],
        },
        "per_date_response_status": [],
        "target_window_response_row_count": None,
        "grid_assignment": {
            "method": "EPSG:4326 to EPSG:6933; Gold ix/iy and origin/resolution",
            "study_region_membership_verified": False,
            "worldcover_point_class_verified": False,
            "worldcover_point_class_verification_scope": (
                "in-study-region detections; outside-region points are not sampled; "
                "false when there are no in-region detections"
            ),
            "gold_forest_cell_eligibility_verified": False,
            "gold_forest_cell_eligibility_scope": (
                "hash-verified Gold forest_fraction inventory and threshold; "
                "per-observation status is null when no Gold grid cell matches"
            ),
            "grid_id_is_a_label": False,
        },
        "gold_spatial_verification": {
            "study_region_geometry": "hash-verified Gold province geometry; point tested with covers",
            "study_region_path": source["spatial_context"]["study_region_path"].relative_to(ROOT).as_posix(),
            "study_region_sha256": source["spatial_context"]["study_region_sha256"],
            "worldcover_source_manifest_path": source["spatial_context"]["source_manifest_path"].relative_to(ROOT).as_posix(),
            "worldcover_source_manifest_sha256": source["spatial_context"]["source_manifest_sha256"],
            "worldcover_tiles": [
                {"path": tile["path"].relative_to(ROOT).as_posix(),
                 "sha256": tile["sha256"]}
                for tile in source["spatial_context"]["worldcover_tiles"]
            ],
            "worldcover_tree_cover_class": source["spatial_context"]["worldcover_tree_class"],
            "gold_cell_forest_fraction_threshold": source["spatial_context"]["forest_threshold"],
            "point_sampling_method": "WorldCover raster pixel sampled at FIRMS latitude/longitude",
            "observations_are_finalized_labels": False,
            "observation_summary": None,
        },
        "target_window_unique_record_count": None,
        "target_window_duplicate_rows_removed": None,
        "target_window_grid_match_count": None,
        "label": {
            "values_written": False,
            "label_maturity_status": "unverified",
            "label_available_at_utc": None,
            "settlement_status": "pending_provider_verification",
            "availability_method": None,
            "reason": (
                "The product-wide availability range only permits an Area API attempt; "
                "the response and local receipt time do not prove complete observation "
                "coverage or provider finalization time."
            ),
        },
        "training_ready": False,
        "artifacts": [],
    }
    manifest_path = output_dir / "manifest.json"
    _write_json_atomic(manifest_path, manifest)
    try:
        _write_bytes_atomic(availability_artifact_path, check_snapshot["body"])
        manifest["artifacts"].append({
            "path": availability_record["response_path"],
            "sha256": availability_record["response_sha256"],
            "bytes": availability_record["response_bytes"],
            "role": "product_date_range_retrieval_precondition_only",
        })
        _write_json_atomic(manifest_path, manifest)
        for index, request in enumerate(plan["requests"], start=1):
            actual_url = (
                "https://firms.modaps.eosdis.nasa.gov/api/area/csv/"
                f"{map_key}/{FIRMS_PRODUCT}/{bbox}/{request['days']}/{request['start_date']}"
            )
            body = bounded_download(actual_url, seconds=90, attempts=2)
            received_at = datetime.now(UTC)
            artifact_name = f"firms_area_{index:02d}_{request['start_date']}.csv"
            artifact_path = output_dir / "bronze" / artifact_name
            _write_bytes_atomic(artifact_path, body)
            artifact = {
                "path": artifact_path.relative_to(ROOT).as_posix(),
                "sha256": _sha256_bytes(body),
                "bytes": len(body),
            }
            manifest["artifacts"].append(artifact)
            response_record = {
                **request,
                "response_path": artifact["path"],
                "response_sha256": artifact["sha256"],
                "response_bytes": artifact["bytes"],
                "response_received_at_utc": received_at.isoformat(),
                "response_schema_valid": None,
                "raw_response_rows_filtered_to_exact_target_window": False,
            }
            manifest["source"]["responses"].append(response_record)
            _write_json_atomic(manifest_path, manifest)
            try:
                frame, counts, target_rows = _validate_response(
                    body, request["requested_dates"], bounds,
                    source["issue_time"], source["target_end"],
                )
            except Exception as error:
                response_record["response_schema_valid"] = False
                response_record["validation_error"] = (
                    f"{type(error).__name__}:{str(error)[:160]}"
                )
                _write_json_atomic(manifest_path, manifest)
                raise
            response_record["response_schema_valid"] = True
            response_record["record_count"] = len(frame)
            response_record["record_count_by_acq_date"] = counts
            response_record["target_window_record_count"] = len(target_rows)
            artifact["record_count"] = len(frame)
            if not target_rows.empty:
                target_rows["source_response_sha256"] = artifact["sha256"]
                target_rows["source_response_path"] = artifact["path"]
                target_detections.append(target_rows)
            for date in request["requested_dates"]:
                manifest["per_date_response_status"].append({
                    "date": date,
                    "status": "response_parsed_coverage_unverified",
                    "record_count": counts[date],
                    "source_response_sha256": artifact["sha256"],
                })
            _write_json_atomic(manifest_path, manifest)
        if target_detections:
            normalized = pd.concat(target_detections, ignore_index=True)
        else:
            normalized = pd.DataFrame(columns=[
                "latitude", "longitude", "acq_date", "acq_time", "acq_datetime_utc",
                "source_response_sha256", "source_response_path",
            ])
        response_row_count = sum(
            int(response.get("target_window_record_count", 0))
            for response in manifest["source"]["responses"]
        )
        deduplication_keys = [column for column in (
            "latitude", "longitude", "acq_date", "acq_time", "satellite", "instrument"
        ) if column in normalized.columns]
        before_deduplication = len(normalized)
        normalized = normalized.drop_duplicates(subset=deduplication_keys, keep="first").reset_index(drop=True)
        duplicate_rows_removed = before_deduplication - len(normalized)
        normalized = _attach_grid_cell_ids(normalized, source["grid_info"])
        normalized, spatial_metrics = _attach_gold_spatial_evidence(
            normalized, source["spatial_context"]
        )
        manifest["grid_assignment"]["study_region_membership_verified"] = True
        manifest["grid_assignment"]["worldcover_point_class_verified"] = (
            spatial_metrics["in_study_region_count"] > 0
            and spatial_metrics["in_region_worldcover_unverified_count"] == 0
        )
        manifest["grid_assignment"]["gold_forest_cell_eligibility_verified"] = True
        manifest["gold_spatial_verification"]["observation_summary"] = spatial_metrics
        normalized_path = output_dir / "silver" / "firms_target_window_detections.csv"
        _write_bytes_atomic(normalized_path, normalized.to_csv(index=False).encode("utf-8"))
        manifest["artifacts"].append({
            "path": normalized_path.relative_to(ROOT).as_posix(),
            "sha256": _sha256_file(normalized_path),
            "bytes": normalized_path.stat().st_size,
            "record_count": len(normalized),
            "role": "exact_window_observations_with_grid_id_only_not_labels",
        })
        manifest["target_window_unique_record_count"] = len(normalized)
        manifest["target_window_response_row_count"] = response_row_count
        manifest["target_window_duplicate_rows_removed"] = duplicate_rows_removed
        manifest["outcome_deduplication"] = {
            "method": "drop_duplicates keep first",
            "keys": deduplication_keys,
            "identity_is_provider_event_id": False,
            "semantics": (
                "heuristic row key matching retrospective Gold; raw CSV remains authoritative "
                "for FRP/confidence variants and event-count analysis"
            ),
            "response_rows_before_deduplication": before_deduplication,
            "unique_rows_after_deduplication": len(normalized),
            "duplicate_rows_removed": duplicate_rows_removed,
        }
        manifest["target_window_grid_match_count"] = int(normalized.grid_id.notna().sum())
        manifest["target_window_gold_positive_condition_observation_count"] = int(
            spatial_metrics["observation_meets_gold_positive_conditions_count"]
        )
        manifest["status"] = "complete"
        manifest["completed_at_utc"] = datetime.now(UTC).isoformat()
        manifest["labels_assigned"] = False
        manifest["training_ready"] = False
        _write_json_atomic(manifest_path, manifest)
        return {
            "status": "complete",
            "archive_id": source["archive_id"],
            "snapshot_id": output_dir.name,
            "output_dir": str(output_dir),
            "standard_processing_date_range_covered": True,
            "standard_processing_availability": manifest["standard_processing_availability"],
            "response_count": len(manifest["source"]["responses"]),
            "target_window_unique_record_count": len(normalized),
            "target_window_response_row_count": response_row_count,
            "target_window_duplicate_rows_removed": duplicate_rows_removed,
            "target_window_grid_match_count": int(normalized.grid_id.notna().sum()),
            "target_window_gold_positive_condition_observation_count": int(
                spatial_metrics["observation_meets_gold_positive_conditions_count"]
            ),
            "labels_assigned": False,
            "label_maturity_status": "unverified",
            "training_ready": False,
        }
    except Exception as error:
        manifest["status"] = "failed"
        manifest["failed_at_utc"] = datetime.now(UTC).isoformat()
        manifest["error"] = f"{type(error).__name__}:{str(error)[:160]}"
        _write_json_atomic(manifest_path, manifest)
        return {"status": "failed", "archive_id": source["archive_id"],
                "snapshot_id": output_dir.name,
                "output_dir": str(output_dir),
                "error": manifest["error"], "training_ready": False}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-id", required=True,
                        help="completed forecast archive under operational_sources")
    parser.add_argument("--execute", action="store_true",
                        help="fetch and immutably archive FIRMS CSV responses; default is no-write dry-run")
    args = parser.parse_args()
    try:
        result = execute(args.archive_id) if args.execute else create_plan(args.archive_id)
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
        return 0 if result.get("status") in {
            "complete", "dry_run", "waiting_for_standard_processing",
        } else 1
    except Exception as error:
        print(json.dumps({"status": "failed",
                          "error": f"{type(error).__name__}:{str(error)[:160]}"},
                         ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
