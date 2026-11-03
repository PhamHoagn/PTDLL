"""Build a retrospective, observation-only inventory from local FIRMS NRT data.

This command is offline-only. The default mode validates and plans without
writing. The execute option writes a derived inventory under
data/wildfire_reference_imports/firms_nrt; it never changes Bronze, Gold,
operational outcome archives, candidate/evidence roots, or training bundles.
The output is a point-observation inventory, not a fire label dataset.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import stat
import sys
import uuid
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Any

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import rasterio
from pyproj import Transformer
from rasterio.windows import Window
from shapely.geometry import Point
from shapely.ops import unary_union

import archive_operational_outcomes as outcome_archiver


ROOT = Path(__file__).resolve().parent
BRONZE_ROOT = ROOT / "data" / "bronze" / "NASA_FIRMS"
DEFAULT_BATCH_ID = "3212b3d2-2c04-4c01-b0b9-7e73d24b46b0"
DEFAULT_GOLD_RUN_ID = "risk_2022_2025_offline_cache_e2e_20261101_03"
DEFAULT_MANIFEST_PATH = (
    BRONZE_ROOT / "year=2026" / "month=10" / "day=16"
    / DEFAULT_BATCH_ID / "manifest.json"
)
UTC = timezone.utc
NRT_PRODUCTS = {"VIIRS_NOAA20_NRT", "VIIRS_NOAA21_NRT"}
FIRMS_AREA_ENDPOINT_TEMPLATE = (
    "https://firms.modaps.eosdis.nasa.gov/api/area/csv/"
    "[MAP_KEY]/[SOURCE]/[BBOX]/1/[DATE]"
)
CSV_COLUMNS = {
    "latitude", "longitude", "bright_ti4", "scan", "track", "acq_date",
    "acq_time", "satellite", "instrument", "confidence", "version",
    "bright_ti5", "frp", "daynight",
}
MAX_DATE_SPAN_DAYS = 31
MAX_SOURCE_FILE_BYTES = 16 * 1024 * 1024
MAX_SOURCE_TOTAL_BYTES = 64 * 1024 * 1024
MAX_SOURCE_ROWS = 250_000
MAX_SOURCE_MANIFEST_BYTES = 2 * 1024 * 1024
MAX_GOLD_MANIFEST_BYTES = 8 * 1024 * 1024
MAX_GOLD_SOURCE_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_GOLD_GRID_BYTES = 64 * 1024 * 1024
MAX_GOLD_GRID_ROWS = 100_000
MAX_GOLD_STUDY_REGION_BYTES = 64 * 1024 * 1024
MAX_REFERENCE_OUTPUT_BYTES = 256 * 1024 * 1024
MAX_REFERENCE_UNCOMPRESSED_BYTES = 128 * 1024 * 1024
MAX_REFERENCE_ROW_GROUPS = 128
REFERENCE_OUTPUT_COLUMNS_V1 = [
    "latitude", "longitude", "bright_ti4", "scan", "track", "acq_date",
    "acq_time", "satellite", "instrument", "confidence", "version",
    "bright_ti5", "frp", "daynight", "acq_datetime_utc",
    "source_batch_id", "source_batch_manifest_sha256", "source_product",
    "source_file", "source_file_sha256", "source_file_data_row_number",
    "source_reused_from_batch_id", "source_original_ingested_at_utc",
    "source_ingested_at_utc", "source_batch_started_at_utc",
    "source_observation_id", "observation_record_type", "label_assigned",
    "training_ready", "grid_id", "grid_assignment_status",
    "grid_forest_fraction", "gold_forest_cell_eligible",
    "study_region_membership", "study_region_membership_verified",
    "worldcover_point_class", "worldcover_point_class_status",
    "worldcover_point_class_verified", "worldcover_tree_cover_point",
    "gold_spatial_observation_status",
    "gold_spatial_positive_observation_criteria_met",
]
REFERENCE_OUTPUT_TYPES_V1 = {
    **{name: "double" for name in (
        "latitude", "longitude", "bright_ti4", "scan", "track", "bright_ti5",
        "frp", "grid_forest_fraction",
    )},
    **{name: "string" for name in (
        "acq_date", "satellite", "instrument", "confidence", "version",
        "daynight", "source_batch_id", "source_batch_manifest_sha256",
        "source_product", "source_file", "source_file_sha256",
        "source_reused_from_batch_id", "source_original_ingested_at_utc",
        "source_ingested_at_utc", "source_batch_started_at_utc",
        "source_observation_id", "observation_record_type", "grid_id",
        "grid_assignment_status", "study_region_membership",
        "worldcover_point_class_status", "gold_spatial_observation_status",
    )},
    **{name: "int64" for name in (
        "acq_time", "source_file_data_row_number", "worldcover_point_class",
    )},
    **{name: "bool" for name in (
        "label_assigned", "training_ready", "gold_forest_cell_eligible",
        "study_region_membership_verified", "worldcover_point_class_verified",
        "worldcover_tree_cover_point",
        "gold_spatial_positive_observation_criteria_met",
    )},
    "acq_datetime_utc": "timestamp[ns, tz=UTC]",
}
INDEPENDENT_SPATIAL_COLUMNS = [
    "grid_id", "grid_assignment_status", "grid_forest_fraction",
    "gold_forest_cell_eligible", "study_region_membership",
    "study_region_membership_verified", "worldcover_point_class",
    "worldcover_point_class_status", "worldcover_point_class_verified",
    "worldcover_tree_cover_point", "gold_spatial_observation_status",
    "gold_spatial_positive_observation_criteria_met",
]
REFERENCE_WORLDCOVER_TREE_CLASS = 10
REFERENCE_WORLDCOVER_CLASSES = frozenset(
    {10, 20, 30, 40, 50, 60, 70, 80, 90, 95, 100}
)


class InventoryCleanupError(OSError):
    """Signals that failed cleanup may have left a temporary output directory."""


def _set_operation_state(
    error: BaseException,
    *,
    writes_may_have_occurred: bool,
    partial_output_may_remain: bool,
    published_output: bool,
) -> None:
    error.inventory_writes_may_have_occurred = writes_may_have_occurred
    error.inventory_partial_output_may_remain = partial_output_may_remain
    error.inventory_published_output = published_output


def _optional_utc_timestamp(value: Any, field: str) -> str | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field}_timestamp_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_timestamp_must_be_utc")
    return parsed.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _read_limited(path: Path, maximum_bytes: int, code: str) -> bytes:
    body = bytearray()
    with path.open("rb") as stream:
        while len(body) <= maximum_bytes:
            block = stream.read(min(1024 * 1024, maximum_bytes + 1 - len(body)))
            if not block:
                break
            body.extend(block)
    if len(body) > maximum_bytes:
        raise ValueError(code)
    return bytes(body)


def _parse_json_body(body: bytes, code: str) -> dict[str, Any]:
    try:
        value = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _count_csv_rows(body: bytes, filename: str) -> int:
    try:
        reader = csv.reader(io.StringIO(body.decode("utf-8-sig", errors="strict")))
        next(reader)
        rows = 0
        for _row in reader:
            rows += 1
            if rows > MAX_SOURCE_ROWS:
                raise ValueError(f"bronze_csv_actual_row_limit_exceeded:{filename}")
        return rows
    except (UnicodeDecodeError, csv.Error, StopIteration) as error:
        raise ValueError(f"bronze_csv_row_scan_failed:{filename}") from error


def _path_has_reparse_point(path: Path) -> bool:
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    if callable(is_junction) and is_junction():
        return True
    try:
        attributes = path.stat().st_file_attributes
    except (AttributeError, FileNotFoundError):
        return False
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _path_exists(path: Path) -> bool:
    try:
        path.stat()
    except FileNotFoundError:
        return False
    return True


def _validated_reference_root() -> Path:
    repo_root = ROOT.resolve(strict=True)
    reference_root = repo_root / "data" / "wildfire_reference_imports" / "firms_nrt"
    current = repo_root
    for part in ("data", "wildfire_reference_imports", "firms_nrt"):
        current = current / part
        if _path_has_reparse_point(current):
            raise ValueError("reference_root_contains_reparse_point")
        if current.exists():
            resolved = current.resolve(strict=True)
            if not resolved.is_relative_to(repo_root):
                raise ValueError("reference_root_escapes_repository")
    return reference_root


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", value
    ):
        raise ValueError(f"{field}_invalid")
    return value


def _resolve_input_manifest(value: str
                            ) -> tuple[Path, Path, dict[str, Any], str]:
    manifest_path = Path(value)
    if not manifest_path.is_absolute():
        manifest_path = ROOT / manifest_path
    manifest_path = manifest_path.resolve(strict=True)
    repo_root = ROOT.resolve(strict=True)
    bronze_root = BRONZE_ROOT.resolve(strict=True)
    if not bronze_root.is_relative_to(repo_root) or bronze_root == repo_root:
        raise ValueError("bronze_root_escapes_repository")
    if (manifest_path.name != "manifest.json"
            or not manifest_path.is_relative_to(bronze_root)
            or not manifest_path.is_file()):
        raise ValueError("manifest_must_be_inside_local_nasa_firms_bronze")
    if manifest_path.stat().st_size > MAX_SOURCE_MANIFEST_BYTES:
        raise ValueError("bronze_manifest_byte_limit_exceeded")
    batch_dir = manifest_path.parent.resolve(strict=True)
    manifest_body = _read_limited(
        manifest_path,
        MAX_SOURCE_MANIFEST_BYTES,
        "bronze_manifest_byte_limit_exceeded",
    )
    try:
        manifest = json.loads(manifest_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("bronze_batch_manifest_invalid") from error
    if not isinstance(manifest, dict):
        raise ValueError("bronze_batch_manifest_invalid")
    batch_id = _safe_id(manifest.get("batch_id"), "batch_id")
    if batch_dir.name != batch_id:
        raise ValueError("bronze_batch_directory_id_mismatch")
    if (manifest.get("source") != "NASA_FIRMS"
            or manifest.get("status") != "succeeded"
            or manifest.get("is_synthetic") is not False
            or manifest.get("errors") not in ([], None)):
        raise ValueError("bronze_batch_not_complete_authentic_local_source")
    return manifest_path, batch_dir, manifest, hashlib.sha256(
        manifest_body
    ).hexdigest()


def _validate_batch_inventory(batch_dir: Path, manifest: dict[str, Any]
                              ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    options = manifest.get("options")
    if not isinstance(options, dict) or options.get("purpose") != "historical_gold":
        raise ValueError("bronze_batch_purpose_not_supported")
    sensors = options.get("sensors")
    if (not isinstance(sensors, list) or not sensors
            or any(not isinstance(sensor, str) for sensor in sensors)
            or set(sensors) - NRT_PRODUCTS or len(sensors) != len(set(sensors))):
        raise ValueError("bronze_batch_nrt_product_list_invalid")
    try:
        first_day = datetime.strptime(options["start_date"], "%Y-%m-%d").date()
        last_day = datetime.strptime(options["end_date"], "%Y-%m-%d").date()
        bbox_values = [float(item) for item in str(options["bbox"]).split(",")]
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("bronze_batch_query_metadata_invalid") from error
    if (last_day < first_day
            or (last_day - first_day).days + 1 > MAX_DATE_SPAN_DAYS
            or len(bbox_values) != 4
            or not all(pd.notna(item) for item in bbox_values)):
        raise ValueError("bronze_batch_query_metadata_invalid")
    west, south, east, north = bbox_values
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError("bronze_batch_bbox_invalid")

    expected_days: dict[tuple[str, str], str] = {}
    day = first_day
    while day <= last_day:
        for sensor in sensors:
            expected_days[(sensor, day.isoformat())] = (
                f"{sensor}-{day.isoformat()}.csv"
            )
        day += timedelta(days=1)

    requested = manifest.get("requested_product_days")
    if not isinstance(requested, list):
        raise ValueError("bronze_requested_product_days_missing")
    requested_map: dict[tuple[str, str], dict[str, Any]] = {}
    for item in requested:
        if not isinstance(item, dict):
            raise ValueError("bronze_requested_product_day_invalid")
        key = (item.get("sensor"), item.get("date"))
        if key not in expected_days or key in requested_map:
            raise ValueError("bronze_requested_product_day_unexpected_or_duplicate")
        if item.get("file") != expected_days[key]:
            raise ValueError("bronze_requested_product_day_file_mismatch")
        requested_map[key] = item
    if set(requested_map) != set(expected_days):
        raise ValueError("bronze_requested_product_day_coverage_incomplete")
    requested_rows = [item.get("records") for item in requested_map.values()]
    if (any(type(count) is not int or count < 0 for count in requested_rows)
            or sum(requested_rows) > MAX_SOURCE_ROWS):
        raise ValueError("bronze_requested_product_row_limit_exceeded")

    files = manifest.get("files")
    if not isinstance(files, list):
        raise ValueError("bronze_file_inventory_missing")
    file_map: dict[str, dict[str, Any]] = {}
    for item in files:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            raise ValueError("bronze_file_inventory_entry_invalid")
        name = item["name"]
        if Path(name).name != name or name in file_map:
            raise ValueError("bronze_file_name_invalid_or_duplicate")
        file_map[name] = item
    expected_names = set(expected_days.values()) | {"availability.txt"}
    if set(file_map) != expected_names:
        raise ValueError("bronze_file_inventory_not_exact")
    declared_sizes = [item.get("bytes") for item in file_map.values()]
    if (any(type(size) is not int or size < 0
            or size > MAX_SOURCE_FILE_BYTES for size in declared_sizes)
            or sum(declared_sizes) > MAX_SOURCE_TOTAL_BYTES):
        raise ValueError("bronze_source_byte_limit_exceeded")

    verified_files: list[dict[str, Any]] = []
    total_actual_bytes = 0
    for name, entry in file_map.items():
        file_path = (batch_dir / name).resolve(strict=True)
        if (not file_path.is_relative_to(batch_dir.resolve())
                or not file_path.is_file()):
            raise ValueError("bronze_file_path_invalid")
        expected_size = entry.get("bytes")
        expected_hash = entry.get("sha256")
        actual_size = file_path.stat().st_size
        remaining_total = MAX_SOURCE_TOTAL_BYTES - total_actual_bytes
        if (actual_size > MAX_SOURCE_FILE_BYTES
                or actual_size > remaining_total):
            raise ValueError(f"bronze_source_actual_byte_limit_exceeded:{name}")
        body = _read_limited(
            file_path,
            min(MAX_SOURCE_FILE_BYTES, remaining_total),
            f"bronze_source_actual_byte_limit_exceeded:{name}",
        )
        if (type(expected_size) is not int or expected_size < 0
                or not isinstance(expected_hash, str)
                or len(body) != expected_size or len(body) != actual_size
                or hashlib.sha256(body).hexdigest() != expected_hash):
            raise ValueError(f"bronze_file_integrity_mismatch:{name}")
        total_actual_bytes += len(body)
        verified_files.append({
            "name": name,
            "path": file_path,
            "bytes": expected_size,
            "sha256": expected_hash,
            "body": body,
            "manifest_entry": entry,
        })
    if "availability.txt" not in file_map:
        raise ValueError("bronze_availability_metadata_missing")

    verified_csvs = []
    verified_file_by_name = {item["name"]: item for item in verified_files}
    total_actual_rows = 0
    for key, expected_name in expected_days.items():
        entry = file_map[expected_name]
        requested_entry = requested_map[key]
        params = entry.get("params")
        if (not isinstance(params, dict)
                or params.get("sensor") != key[0]
                or params.get("bbox") != options["bbox"]
                or params.get("days") != 1
                or params.get("start_date") != key[1]
                or entry.get("endpoint") != FIRMS_AREA_ENDPOINT_TEMPLATE):
            raise ValueError(f"bronze_csv_request_metadata_mismatch:{expected_name}")
        if (type(entry.get("records")) is not int
                or entry["records"] != requested_entry.get("records")):
            raise ValueError(f"bronze_csv_record_count_manifest_mismatch:{expected_name}")
        file_path = verified_file_by_name[expected_name]["path"]
        body = verified_file_by_name[expected_name]["body"]
        try:
            scanned_rows = _count_csv_rows(body, expected_name)
            frame, per_day_counts, _ = outcome_archiver._validate_response(
                body,
                [key[1]],
                {"west": west, "south": south, "east": east, "north": north},
                datetime.combine(
                    datetime.strptime(key[1], "%Y-%m-%d").date(),
                    datetime.min.time(), tzinfo=UTC,
                ),
                datetime.combine(
                    datetime.strptime(key[1], "%Y-%m-%d").date(),
                    datetime.min.time(), tzinfo=UTC,
                ) + timedelta(days=1),
            )
        except (UnicodeDecodeError, ValueError) as error:
            raise ValueError(f"bronze_csv_validation_failed:{expected_name}") from error
        if not CSV_COLUMNS.issubset(frame.columns):
            raise ValueError(f"bronze_csv_nrt_schema_missing:{expected_name}")
        if len(frame) != entry["records"] or per_day_counts[key[1]] != entry["records"]:
            raise ValueError(f"bronze_csv_actual_record_count_mismatch:{expected_name}")
        if scanned_rows != len(frame):
            raise ValueError(f"bronze_csv_parser_row_count_mismatch:{expected_name}")
        total_actual_rows += scanned_rows
        if total_actual_rows > MAX_SOURCE_ROWS:
            raise ValueError("bronze_csv_combined_row_limit_exceeded")
        if not frame.empty:
            satellite_code = "N20" if "NOAA20" in key[0] else "N21"
            if (not frame["satellite"].astype(str).eq(satellite_code).all()
                    or not frame["instrument"].astype(str).str.upper().eq("VIIRS").all()
                    or not frame["version"].astype(str).str.endswith("NRT").all()):
                raise ValueError(f"bronze_csv_sensor_or_product_mismatch:{expected_name}")
        verified_csvs.append({
            "sensor": key[0],
            "date": key[1],
            "path": file_path,
            "bytes": entry["bytes"],
            "sha256": entry["sha256"],
            "records": entry["records"],
            "manifest_entry": entry,
            "frame": frame,
        })
    return verified_csvs, {
        "bbox": {"west": west, "south": south, "east": east, "north": north},
        "availability_file": next(
            item for item in verified_files if item["name"] == "availability.txt"
        ),
        "all_verified_files": verified_files,
    }


def _load_gold(gold_run_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
    gold_run_id = _safe_id(gold_run_id, "gold_run_id")
    manifest_path = (
        ROOT / "data" / "wildfire_risk" / gold_run_id / "manifest.json"
    ).resolve(strict=True)
    gold_run_root = (
        ROOT / "data" / "wildfire_risk" / gold_run_id
    ).resolve(strict=True)
    if (gold_run_root == ROOT.resolve(strict=True)
            or not gold_run_root.is_relative_to(
                (ROOT / "data" / "wildfire_risk").resolve(strict=True)
            )):
        raise ValueError("gold_run_root_path_invalid")
    if not manifest_path.is_relative_to(
        gold_run_root):
        raise ValueError("gold_manifest_path_invalid")
    if manifest_path.stat().st_size > MAX_GOLD_MANIFEST_BYTES:
        raise ValueError("gold_manifest_byte_limit_exceeded")
    gold_manifest_body = _read_limited(
        manifest_path,
        MAX_GOLD_MANIFEST_BYTES,
        "gold_manifest_byte_limit_exceeded",
    )
    gold_manifest = _parse_json_body(
        gold_manifest_body, "gold_manifest_invalid"
    )
    if (gold_manifest.get("status") != "complete"
            or gold_manifest.get("run_id") != gold_run_id):
        raise ValueError("gold_run_not_complete_or_id_mismatch")
    grid_contract = gold_manifest.get("grid")
    if (not isinstance(grid_contract, dict)
            or grid_contract.get("crs") != "EPSG:6933"):
        raise ValueError("gold_grid_crs_contract_invalid")
    grid_path = outcome_archiver._gold_output_path_by_suffix(
        gold_manifest, "gold/grid_5000m.parquet", "gold_grid"
    )
    if grid_path.stat().st_size > MAX_GOLD_GRID_BYTES:
        raise ValueError("gold_grid_byte_limit_exceeded")
    grid_entry = outcome_archiver._gold_output_entry(
        gold_manifest, grid_path, "gold_grid"
    )
    source_manifest_path = outcome_archiver._gold_output_path_by_suffix(
        gold_manifest, "source_manifest.json", "gold_source_manifest"
    )
    if source_manifest_path.stat().st_size > MAX_GOLD_SOURCE_MANIFEST_BYTES:
        raise ValueError("gold_source_manifest_byte_limit_exceeded")
    source_manifest_entry = outcome_archiver._gold_output_entry(
        gold_manifest, source_manifest_path, "gold_source_manifest"
    )
    if (not grid_path.is_relative_to(gold_run_root)
            or not source_manifest_path.is_relative_to(gold_run_root)):
        raise ValueError("gold_output_references_another_run")
    source_manifest_body = _read_limited(
        source_manifest_path,
        MAX_GOLD_SOURCE_MANIFEST_BYTES,
        "gold_source_manifest_byte_limit_exceeded",
    )
    source_manifest_sha256 = hashlib.sha256(source_manifest_body).hexdigest()
    if source_manifest_sha256 != source_manifest_entry["sha256"]:
        raise ValueError("gold_source_manifest_hash_mismatch")
    source_manifest = _parse_json_body(
        source_manifest_body, "gold_source_manifest_invalid"
    )
    region_path = outcome_archiver._gold_output_path_by_suffix(
        gold_manifest, "silver/study_provinces.parquet", "gold_study_region"
    )
    if region_path.stat().st_size > MAX_GOLD_STUDY_REGION_BYTES:
        raise ValueError("gold_study_region_byte_limit_exceeded")
    region_entry = outcome_archiver._gold_output_entry(
        gold_manifest, region_path, "gold_study_region"
    )
    if not region_path.is_relative_to(gold_run_root):
        raise ValueError("gold_study_region_references_another_run")
    spatial_context = outcome_archiver._load_gold_spatial_context(
        gold_manifest, gold_run_id
    )
    if (spatial_context["source_manifest_path"] != source_manifest_path
            or spatial_context["source_manifest_sha256"] != source_manifest_sha256
            or spatial_context["study_region_path"] != region_path
            or spatial_context["study_region_sha256"] != region_entry["sha256"]):
        raise ValueError("gold_spatial_context_manifest_mismatch")
    worldcover_records = [
        item for item in source_manifest.get("sources", [])
        if isinstance(item, dict)
        and item.get("source") == "ESA WorldCover 2021 v200"
    ]
    if len(worldcover_records) != 1:
        raise ValueError("gold_worldcover_source_not_unique")
    worldcover_files = worldcover_records[0].get("files")
    if not isinstance(worldcover_files, list):
        raise ValueError("gold_worldcover_file_inventory_missing")
    worldcover_sidecars = []
    for item in worldcover_files:
        if not isinstance(item, dict):
            raise ValueError("gold_worldcover_file_record_invalid")
        sidecar_path = outcome_archiver._resolve_repo_file(
            item.get("request_sidecar"), "gold_worldcover_request_sidecar"
        )
        sidecar_sha256 = item.get("request_sidecar_sha256")
        if (not isinstance(sidecar_sha256, str)
                or _sha256_file(sidecar_path) != sidecar_sha256):
            raise ValueError("gold_worldcover_request_sidecar_integrity_mismatch")
        worldcover_sidecars.append({
            "path": sidecar_path,
            "sha256": sidecar_sha256,
        })
    required = [
        "grid_id", "ix", "iy", "grid_origin_x_m", "grid_origin_y_m",
        "spatial_resolution_m", "center_lon", "center_lat", "forest_fraction",
    ]
    try:
        grid = pd.read_parquet(grid_path, columns=required)
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("gold_grid_schema_or_read_error") from error
    if (grid.empty or len(grid) > MAX_GOLD_GRID_ROWS
            or grid["grid_id"].isna().any()
            or grid["grid_id"].duplicated().any()
            or grid.duplicated(["ix", "iy"]).any()):
        raise ValueError("gold_grid_empty_or_duplicate_keys")
    for column in ("ix", "iy"):
        values = pd.to_numeric(grid[column], errors="coerce")
        if (values.isna().any() or not values.mod(1).eq(0).all()):
            raise ValueError(f"gold_grid_index_invalid:{column}")
        grid[column] = values.astype("int64")
    for column, low, high in (
        ("center_lat", -90, 90), ("center_lon", -180, 180),
    ):
        values = pd.to_numeric(grid[column], errors="coerce")
        if values.isna().any() or not values.between(low, high).all():
            raise ValueError(f"gold_grid_coordinate_invalid:{column}")
    for column in (
        "grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m",
    ):
        values = pd.to_numeric(grid[column], errors="coerce")
        if values.isna().any() or values.nunique() != 1:
            raise ValueError(f"gold_grid_definition_invalid:{column}")
    forest_fraction = pd.to_numeric(grid["forest_fraction"], errors="coerce")
    known_forest_fraction = forest_fraction.dropna()
    if (known_forest_fraction.empty
            or not known_forest_fraction.between(0, 1).all()):
        raise ValueError("gold_grid_forest_fraction_invalid")
    grid_size = float(grid["spatial_resolution_m"].iloc[0])
    contract_size = pd.to_numeric(
        pd.Series([grid_contract.get("size_m")]), errors="coerce"
    ).iloc[0]
    if (not pd.notna(grid_size) or grid_size <= 0
            or not pd.notna(contract_size) or float(contract_size) != grid_size):
        raise ValueError("gold_grid_resolution_invalid")
    for grid_column, contract_key in (
        ("grid_origin_x_m", "origin_x_m"),
        ("grid_origin_y_m", "origin_y_m"),
    ):
        contract_origin = pd.to_numeric(
            pd.Series([grid_contract.get(contract_key)]), errors="coerce"
        ).iloc[0]
        actual_origin = float(grid[grid_column].iloc[0])
        if not pd.notna(contract_origin) or float(contract_origin) != actual_origin:
            raise ValueError(f"gold_grid_origin_contract_invalid:{grid_column}")
    grid_info = {
        "grid_crs": "EPSG:6933",
        "grid_origin_x_m": float(grid["grid_origin_x_m"].iloc[0]),
        "grid_origin_y_m": float(grid["grid_origin_y_m"].iloc[0]),
        "grid_size_m": grid_size,
        "grid_lookup": {
            (int(row.ix), int(row.iy)): str(row.grid_id)
            for row in grid.itertuples(index=False)
        },
        "grid_forest_fraction_lookup": {
            (int(row.ix), int(row.iy)): (
                None if pd.isna(row.forest_fraction)
                else float(row.forest_fraction)
            )
            for row in grid.itertuples(index=False)
        },
        "forest_threshold": spatial_context["forest_threshold"],
    }
    grid_contract_threshold = pd.to_numeric(
        pd.Series([grid_contract.get("forest_threshold")]), errors="coerce"
    ).iloc[0]
    if (not pd.notna(grid_contract_threshold)
            or float(grid_contract_threshold)
            != float(spatial_context["forest_threshold"])):
        raise ValueError("gold_grid_forest_threshold_contract_mismatch")
    return {
        "run_id": gold_run_id,
        "manifest_path": manifest_path,
        "manifest_sha256": hashlib.sha256(gold_manifest_body).hexdigest(),
        "grid_path": grid_path,
        "grid_sha256": grid_entry["sha256"],
        "grid_bytes": grid_entry["bytes"],
        "source_manifest_path": source_manifest_path,
        "source_manifest_sha256": source_manifest_sha256,
        "study_region_path": region_path,
        "study_region_sha256": region_entry["sha256"],
        "spatial_context": spatial_context,
        "worldcover_sidecars": worldcover_sidecars,
        "grid_info": grid_info,
    }, gold_manifest


def _build_inventory(manifest_sha256: str, batch_manifest: dict[str, Any],
                     csv_files: list[dict[str, Any]], source_info: dict[str, Any],
                     gold: dict[str, Any]
                     ) -> tuple[pd.DataFrame, dict[str, Any]]:
    batch_id = str(batch_manifest["batch_id"])
    batch_started_at = _optional_utc_timestamp(
        batch_manifest.get("started_at"), "batch_started_at"
    )
    output_frames: list[pd.DataFrame] = []
    for item in csv_files:
        entry = item["manifest_entry"]
        frame = item["frame"].copy()
        if len(frame) != item["records"]:
            raise ValueError(f"bronze_csv_row_count_changed:{item['path'].name}")
        frame = frame.reset_index(drop=True)
        frame["source_batch_id"] = batch_id
        frame["source_batch_manifest_sha256"] = manifest_sha256
        frame["source_product"] = item["sensor"]
        frame["source_file"] = item["path"].name
        frame["source_file_sha256"] = item["sha256"]
        frame["source_file_data_row_number"] = range(1, len(frame) + 1)
        frame["source_reused_from_batch_id"] = entry.get("reused_from_batch_id")
        frame["source_original_ingested_at_utc"] = _optional_utc_timestamp(
            entry.get("original_ingested_at"), "source_original_ingested_at"
        )
        frame["source_ingested_at_utc"] = _optional_utc_timestamp(
            entry.get("ingested_at"), "source_ingested_at"
        )
        frame["source_batch_started_at_utc"] = batch_started_at
        identities = (
            f"{item['sha256']}\n{row_number}".encode("utf-8")
            for row_number in frame["source_file_data_row_number"]
        )
        frame["source_observation_id"] = [
            hashlib.sha256(identity).hexdigest() for identity in identities
        ]
        frame["observation_record_type"] = "retrospective_nrt_hotspot_detection"
        frame["label_assigned"] = False
        frame["training_ready"] = False
        output_frames.append(frame)
    observations = pd.concat(output_frames, ignore_index=True)
    if len(observations) != sum(item["records"] for item in csv_files):
        raise ValueError("combined_observation_count_mismatch")
    observations = outcome_archiver._attach_grid_cell_ids(
        observations, gold["grid_info"]
    )
    observations, spatial_metrics = outcome_archiver._attach_gold_spatial_evidence(
        observations, gold["spatial_context"]
    )
    observations = observations.rename(columns={
        "gold_positive_condition_status": "gold_spatial_observation_status",
        "observation_meets_gold_positive_conditions":
            "gold_spatial_positive_observation_criteria_met",
    })
    counts = {
        "observation_rows": int(len(observations)),
        "unique_source_observation_ids": int(
            observations["source_observation_id"].nunique()
        ),
        "sensors": {
            str(key): int(value)
            for key, value in observations["source_product"].value_counts().items()
        },
        "acquisition_dates": {
            str(key): int(value)
            for key, value in observations["acq_date"].value_counts().sort_index().items()
        },
        "grid_assignment_status": {
            str(key): int(value)
            for key, value in observations["grid_assignment_status"]
            .value_counts(dropna=False).items()
        },
        "study_region_membership": {
            str(key): int(value)
            for key, value in observations["study_region_membership"]
            .value_counts(dropna=False).items()
        },
        "worldcover_point_class_status": spatial_metrics[
            "worldcover_class_status_counts"
        ],
        "gold_spatial_observation_status": spatial_metrics[
            "gold_positive_condition_status_counts"
        ],
        "observations_meeting_gold_spatial_positive_conditions": int(
            spatial_metrics[
                "observation_meets_gold_positive_conditions_count"
            ]
        ),
        "distinct_grid_cells_with_matching_observations": int(
            observations.loc[
                observations[
                    "gold_spatial_positive_observation_criteria_met"
                ].eq(True),
                "grid_id",
            ].nunique()
        ),
    }
    if counts["unique_source_observation_ids"] != len(observations):
        raise ValueError("source_observation_identity_collision")
    return observations, counts


def _inventory_id(batch_id: str, gold_run_id: str) -> str:
    return f"firms_nrt_reference_{batch_id[:8]}_{gold_run_id[-18:]}"


def _atomic_json(path: Path, value: dict[str, Any]) -> None:
    temporary = path.with_name(path.name + ".part")
    body = json.dumps(
        value, ensure_ascii=False, indent=2, sort_keys=True,
    ).encode("utf-8")
    with temporary.open("xb") as stream:
        stream.write(body)
        stream.flush()
    temporary.replace(path)


def build(manifest_value: str, gold_run_id: str, execute: bool) -> dict[str, Any]:
    manifest_path, batch_dir, batch_manifest, manifest_sha256 = (
        _resolve_input_manifest(manifest_value)
    )
    csv_files, source_info = _validate_batch_inventory(batch_dir, batch_manifest)
    gold, _ = _load_gold(gold_run_id)
    observations, counts = _build_inventory(
        manifest_sha256, batch_manifest, csv_files, source_info, gold
    )
    spatial_context = gold["spatial_context"]
    if _sha256_file(manifest_path) != manifest_sha256:
        raise ValueError("bronze_manifest_changed_during_inventory_build")
    for item in source_info["all_verified_files"]:
        if _sha256_file(item["path"]) != item["sha256"]:
            raise ValueError(f"bronze_file_changed_during_inventory_build:{item['name']}")
    if (_sha256_file(gold["manifest_path"]) != gold["manifest_sha256"]
            or _sha256_file(gold["grid_path"]) != gold["grid_sha256"]
            or _sha256_file(spatial_context["study_region_path"])
            != spatial_context["study_region_sha256"]
            or _sha256_file(spatial_context["source_manifest_path"])
            != spatial_context["source_manifest_sha256"]):
        raise ValueError("gold_reference_changed_during_inventory_build")
    for tile in spatial_context["worldcover_tiles"]:
        if _sha256_file(tile["path"]) != tile["sha256"]:
            raise ValueError("gold_worldcover_tile_changed_during_inventory_build")
    for sidecar in gold["worldcover_sidecars"]:
        if _sha256_file(sidecar["path"]) != sidecar["sha256"]:
            raise ValueError("gold_worldcover_sidecar_changed_during_inventory_build")

    batch_id = str(batch_manifest["batch_id"])
    inventory_id = _inventory_id(batch_id, gold["run_id"])
    reference_root = _validated_reference_root()
    output_dir = reference_root / inventory_id
    if not output_dir.is_relative_to(reference_root):
        raise ValueError("reference_output_path_invalid")
    if output_dir.exists() or _path_has_reparse_point(output_dir):
        raise FileExistsError("reference_inventory_output_already_exists")
    missing_parent_dirs = []
    parent_cursor = output_dir.parent
    while parent_cursor != ROOT and parent_cursor.is_relative_to(ROOT):
        if not _path_exists(parent_cursor):
            missing_parent_dirs.append(parent_cursor)
        parent_cursor = parent_cursor.parent

    source_files = []
    for item in source_info["all_verified_files"]:
        source_files.append({
            "name": item["name"],
            "bytes": item["bytes"],
            "sha256": item["sha256"],
            "records": item["manifest_entry"].get("records"),
            "sensor": item["manifest_entry"].get("params", {}).get("sensor"),
            "reused_from_batch_id": item["manifest_entry"].get(
                "reused_from_batch_id"
            ),
            "original_ingested_at_utc": _optional_utc_timestamp(
                item["manifest_entry"].get("original_ingested_at"),
                "source_original_ingested_at",
            ),
            "ingested_at_utc": _optional_utc_timestamp(
                item["manifest_entry"].get("ingested_at"),
                "source_ingested_at",
            ),
        })
    source_batch = {
        "batch_id": batch_id,
        "manifest_path": manifest_path.relative_to(ROOT).as_posix(),
        "manifest_sha256": manifest_sha256,
        "source": "NASA_FIRMS",
        "status": batch_manifest["status"],
        "is_synthetic": False,
        "batch_started_at_utc": _optional_utc_timestamp(
            batch_manifest.get("started_at"), "batch_started_at"
        ),
        "finished_at_utc": _optional_utc_timestamp(
            batch_manifest.get("finished_at"), "batch_finished_at"
        ),
        "purpose": batch_manifest["options"]["purpose"],
        "bbox": batch_manifest["options"]["bbox"],
        "start_date": batch_manifest["options"]["start_date"],
        "end_date": batch_manifest["options"]["end_date"],
        "products": sorted(batch_manifest["options"]["sensors"]),
        "files": source_files,
        "availability_metadata_sha256": source_info["availability_file"]["sha256"],
        "availability_metadata_semantics": (
            "metadata_only_not_per_cell_observation_opportunity_or_maturity"
        ),
    }
    artifact = {
        "name": "observations.parquet",
        "rows": len(observations),
        "schema_columns": [str(column) for column in observations.columns],
    }
    report = {
        "schema_version": 1,
        "inventory_id": inventory_id,
        "artifact_role": (
            "retrospective_nrt_observation_inventory_with_positive_spatial_flags"
        ),
        "status": "ready_to_write" if execute else "dry_run",
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_batch": source_batch,
        "gold_reference": {
            "gold_run_id": gold["run_id"],
            "manifest_path": gold["manifest_path"].relative_to(ROOT).as_posix(),
            "manifest_sha256": gold["manifest_sha256"],
            "grid_path": gold["grid_path"].relative_to(ROOT).as_posix(),
            "grid_sha256": gold["grid_sha256"],
            "grid_bytes": gold["grid_bytes"],
            "grid_crs": gold["grid_info"]["grid_crs"],
            "grid_size_m": gold["grid_info"]["grid_size_m"],
            "forest_threshold": gold["grid_info"]["forest_threshold"],
            "study_region_path": spatial_context[
                "study_region_path"
            ].relative_to(ROOT).as_posix(),
            "study_region_sha256": gold["spatial_context"][
                "study_region_sha256"
            ],
            "source_manifest_path": spatial_context[
                "source_manifest_path"
            ].relative_to(ROOT).as_posix(),
            "source_manifest_sha256": spatial_context[
                "source_manifest_sha256"
            ],
            "worldcover_tiles": [
                {
                    "path": tile["path"].relative_to(ROOT).as_posix(),
                    "sha256": tile["sha256"],
                }
                for tile in spatial_context["worldcover_tiles"]
            ],
            "worldcover_request_sidecars": [
                {
                    "path": item["path"].relative_to(ROOT).as_posix(),
                    "sha256": item["sha256"],
                }
                for item in gold["worldcover_sidecars"]
            ],
        },
        "counts": counts,
        "output_artifact": artifact,
        "output_readback_verified": False,
        "label_assigned": False,
        "source_vintage_id": None,
        "candidate_id": None,
        "outcome_snapshot_id": None,
        "label_detection_any": None,
        "label_maturity_status": "unverified",
        "observation_opportunity_status": "unverified",
        "source_authenticity_cryptographically_verified": False,
        "training_ready": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "source_modified": False,
        "limitations": [
            "These rows are NRT sensor detections, not settled 24-hour target labels.",
            "The batch has no matching forecast vintage or candidate.",
            "No-hit cells and empty grid cells are absent from this observation inventory; they are not negative labels.",
            "The broad bounding box extends outside the Gold study region.",
            "availability.txt is not proof of per-cell satellite observation opportunity or label maturity.",
            "WorldCover class 10 is a static 2021 tree-cover proxy, not a 2026 forest inventory.",
            "SHA-256 verifies local byte integrity against the local manifest, not provider authenticity.",
            "NOAA-20 and NOAA-21 rows are retained separately; counts are not unique fire-event counts.",
        ],
        "writes_performed": False,
        "would_write_to": output_dir.relative_to(ROOT).as_posix(),
    }
    if not execute:
        return report
    temporary_dir = output_dir.parent / f".{inventory_id}.{uuid.uuid4().hex}.tmp"
    publication_attempted = False
    try:
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        if _validated_reference_root() != reference_root:
            raise ValueError("reference_root_changed_before_publish")
        if output_dir.exists() or _path_has_reparse_point(output_dir):
            raise FileExistsError("reference_inventory_output_already_exists")
        temporary_dir.mkdir(parents=False, exist_ok=False)
        parquet_path = temporary_dir / artifact["name"]
        temporary_parquet = temporary_dir / (artifact["name"] + ".part")
        observations.to_parquet(temporary_parquet, index=False)
        temporary_parquet.replace(parquet_path)
        report["output_artifact"]["bytes"] = parquet_path.stat().st_size
        report["output_artifact"]["sha256"] = _sha256_file(parquet_path)
        restored = pd.read_parquet(parquet_path)
        if (len(restored) != len(observations)
                or list(restored.columns) != list(observations.columns)
                or restored["source_observation_id"].astype(str).tolist()
                != observations["source_observation_id"].astype(str).tolist()
                or restored["label_assigned"].isna().any()
                or not restored["label_assigned"].eq(False).all()
                or restored["training_ready"].isna().any()
                or not restored["training_ready"].eq(False).all()
                or "label_detection_any" in restored.columns):
            raise ValueError("output_parquet_readback_contract_mismatch")
        if _sha256_file(parquet_path) != report["output_artifact"]["sha256"]:
            raise ValueError("output_parquet_changed_during_readback")
        report["status"] = "complete"
        report["writes_performed"] = True
        report["output_readback_verified"] = True
        _atomic_json(temporary_dir / "manifest.json", report)
        written_manifest_path = temporary_dir / "manifest.json"
        written_manifest = _parse_json_body(
            _read_limited(
                written_manifest_path,
                MAX_SOURCE_MANIFEST_BYTES,
                "output_manifest_byte_limit_exceeded",
            ),
            "output_manifest_readback_invalid",
        )
        if written_manifest != report:
            raise ValueError("output_manifest_readback_mismatch")
        if (_validated_reference_root() != reference_root
                or output_dir.exists() or _path_has_reparse_point(output_dir)):
            raise FileExistsError("reference_inventory_output_already_exists")
        publication_attempted = True
        temporary_dir.replace(output_dir)
        return report
    except BaseException as original_error:
        published_output = False
        try:
            temporary_existed_before_cleanup = (
                _path_exists(temporary_dir)
                or _path_has_reparse_point(temporary_dir)
            )
            published_output = bool(
                publication_attempted and _path_exists(output_dir)
                and not temporary_existed_before_cleanup
            )
            if temporary_existed_before_cleanup:
                shutil.rmtree(temporary_dir, ignore_errors=True)
            temporary_remains = (
                _path_exists(temporary_dir)
                or _path_has_reparse_point(temporary_dir)
            )
            parent_may_remain = any(
                _path_exists(path) for path in missing_parent_dirs
            )
            partial_output_may_remain = bool(
                temporary_remains or (parent_may_remain and not published_output)
            )
            writes_may_have_occurred = bool(
                temporary_existed_before_cleanup or temporary_remains
                or parent_may_remain or published_output
            )
            _set_operation_state(
                original_error,
                writes_may_have_occurred=writes_may_have_occurred,
                partial_output_may_remain=partial_output_may_remain,
                published_output=published_output,
            )
        except BaseException as cleanup_error:
            _set_operation_state(
                cleanup_error,
                writes_may_have_occurred=True,
                partial_output_may_remain=True,
                published_output=published_output,
            )
            raise cleanup_error from original_error
        if temporary_remains:
            cleanup_error = InventoryCleanupError(
                "temporary_output_cleanup_failed:"
                f"{temporary_dir.relative_to(ROOT).as_posix()}"
            )
            _set_operation_state(
                cleanup_error,
                writes_may_have_occurred=writes_may_have_occurred,
                partial_output_may_remain=partial_output_may_remain,
                published_output=published_output,
            )
            raise cleanup_error from original_error
        raise


def _file_signature(info: os.stat_result) -> tuple[int, int, int, int]:
    return (
        info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
    )


def _assert_repo_path(path: Path, allowed_root: Path, field: str) -> Path:
    repo_root = ROOT.resolve(strict=True)
    allowed = allowed_root if allowed_root.is_absolute() else repo_root / allowed_root
    try:
        allowed_relative = allowed.relative_to(repo_root)
    except ValueError as error:
        raise ValueError(f"{field}_root_outside_repository") from error
    cursor = repo_root
    for part in allowed_relative.parts:
        cursor = cursor / part
        if _path_has_reparse_point(cursor):
            raise ValueError(f"{field}_reparse_point_rejected")
    allowed_resolved = allowed.resolve(strict=True)
    if not allowed_resolved.is_relative_to(repo_root):
        raise ValueError(f"{field}_root_invalid")

    candidate = path if path.is_absolute() else allowed / path
    try:
        relative = candidate.relative_to(allowed)
    except ValueError as error:
        raise ValueError(f"{field}_path_outside_allowed_root") from error
    if any(part in {"", ".", ".."} for part in relative.parts):
        raise ValueError(f"{field}_path_invalid")
    cursor = allowed
    for part in relative.parts:
        cursor = cursor / part
        if _path_has_reparse_point(cursor):
            raise ValueError(f"{field}_reparse_point_rejected")
        resolved = cursor.resolve(strict=True)
        if not resolved.is_relative_to(allowed_resolved):
            raise ValueError(f"{field}_path_escaped_root")
    resolved = candidate.resolve(strict=True)
    if resolved == allowed_resolved or not resolved.is_relative_to(allowed_resolved):
        raise ValueError(f"{field}_path_invalid")
    return resolved


def _read_stable_inventory_manifest(path: Path) -> bytes:
    if _path_has_reparse_point(path):
        raise ValueError("reference_manifest_reparse_point_rejected")
    try:
        before_path = path.lstat()
        if not stat.S_ISREG(before_path.st_mode):
            raise ValueError("reference_manifest_not_regular_file")
        if before_path.st_size > MAX_SOURCE_MANIFEST_BYTES:
            raise ValueError("reference_manifest_byte_limit_exceeded")
        with path.open("rb") as stream:
            before_handle = os.fstat(stream.fileno())
            if _file_signature(before_handle) != _file_signature(before_path):
                raise ValueError("reference_manifest_changed_before_read")
            body = stream.read(MAX_SOURCE_MANIFEST_BYTES + 1)
            after_handle = os.fstat(stream.fileno())
        after_path = path.lstat()
    except OSError as error:
        raise ValueError("reference_manifest_unavailable") from error
    if len(body) > MAX_SOURCE_MANIFEST_BYTES:
        raise ValueError("reference_manifest_byte_limit_exceeded")
    if (len(body) != after_path.st_size
            or _file_signature(before_handle) != _file_signature(after_handle)
            or _file_signature(after_handle) != _file_signature(after_path)):
        raise ValueError("reference_manifest_changed_during_read")
    return body


def _parse_reference_manifest(body: bytes) -> dict[str, Any]:
    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("reference_manifest_duplicate_json_key")
            value[key] = item
        return value

    try:
        value = json.loads(body.decode("utf-8"), object_pairs_hook=unique_object)
    except ValueError as error:
        if str(error) == "reference_manifest_duplicate_json_key":
            raise
        raise ValueError("reference_manifest_invalid") from error
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("reference_manifest_invalid") from error
    if not isinstance(value, dict):
        raise ValueError("reference_manifest_invalid")
    return value


def _stable_sha256(path: Path, maximum_bytes: int, field: str) -> tuple[str, int]:
    if _path_has_reparse_point(path):
        raise ValueError(f"{field}_reparse_point_rejected")
    try:
        before_path = path.lstat()
        if not stat.S_ISREG(before_path.st_mode):
            raise ValueError(f"{field}_not_regular_file")
        if before_path.st_size > maximum_bytes:
            raise ValueError(f"{field}_byte_limit_exceeded")
        with path.open("rb") as stream:
            before_handle = os.fstat(stream.fileno())
            if _file_signature(before_handle) != _file_signature(before_path):
                raise ValueError(f"{field}_changed_before_hash")
            digest = hashlib.sha256()
            total = 0
            while True:
                block = stream.read(1024 * 1024)
                if not block:
                    break
                total += len(block)
                if total > maximum_bytes:
                    raise ValueError(f"{field}_byte_limit_exceeded")
                digest.update(block)
            after_handle = os.fstat(stream.fileno())
        after_path = path.lstat()
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if (total != after_path.st_size
            or _file_signature(before_handle) != _file_signature(after_handle)
            or _file_signature(after_handle) != _file_signature(after_path)):
        raise ValueError(f"{field}_changed_while_hashing")
    return digest.hexdigest(), total


def _expected_source_batch(
    manifest_path: Path,
    batch_manifest: dict[str, Any],
    manifest_sha256: str,
    source_info: dict[str, Any],
) -> dict[str, Any]:
    source_files = []
    for item in source_info["all_verified_files"]:
        entry = item["manifest_entry"]
        source_files.append({
            "name": item["name"],
            "bytes": item["bytes"],
            "sha256": item["sha256"],
            "records": entry.get("records"),
            "sensor": entry.get("params", {}).get("sensor"),
            "reused_from_batch_id": entry.get("reused_from_batch_id"),
            "original_ingested_at_utc": _optional_utc_timestamp(
                entry.get("original_ingested_at"), "source_original_ingested_at",
            ),
            "ingested_at_utc": _optional_utc_timestamp(
                entry.get("ingested_at"), "source_ingested_at",
            ),
        })
    options = batch_manifest["options"]
    return {
        "batch_id": str(batch_manifest["batch_id"]),
        "manifest_path": manifest_path.relative_to(ROOT).as_posix(),
        "manifest_sha256": manifest_sha256,
        "source": "NASA_FIRMS",
        "status": batch_manifest["status"],
        "is_synthetic": False,
        "batch_started_at_utc": _optional_utc_timestamp(
            batch_manifest.get("started_at"), "batch_started_at",
        ),
        "finished_at_utc": _optional_utc_timestamp(
            batch_manifest.get("finished_at"), "batch_finished_at",
        ),
        "purpose": options["purpose"],
        "bbox": options["bbox"],
        "start_date": options["start_date"],
        "end_date": options["end_date"],
        "products": sorted(options["sensors"]),
        "files": source_files,
        "availability_metadata_sha256": source_info["availability_file"]["sha256"],
        "availability_metadata_semantics": (
            "metadata_only_not_per_cell_observation_opportunity_or_maturity"
        ),
    }


def _expected_gold_reference(gold: dict[str, Any]) -> dict[str, Any]:
    spatial = gold["spatial_context"]
    return {
        "gold_run_id": gold["run_id"],
        "manifest_path": gold["manifest_path"].relative_to(ROOT).as_posix(),
        "manifest_sha256": gold["manifest_sha256"],
        "grid_path": gold["grid_path"].relative_to(ROOT).as_posix(),
        "grid_sha256": gold["grid_sha256"],
        "grid_bytes": gold["grid_bytes"],
        "grid_crs": gold["grid_info"]["grid_crs"],
        "grid_size_m": gold["grid_info"]["grid_size_m"],
        "forest_threshold": gold["grid_info"]["forest_threshold"],
        "study_region_path": spatial["study_region_path"].relative_to(ROOT).as_posix(),
        "study_region_sha256": spatial["study_region_sha256"],
        "source_manifest_path": spatial["source_manifest_path"].relative_to(ROOT).as_posix(),
        "source_manifest_sha256": spatial["source_manifest_sha256"],
        "worldcover_tiles": [
            {"path": item["path"].relative_to(ROOT).as_posix(),
             "sha256": item["sha256"]}
            for item in spatial["worldcover_tiles"]
        ],
        "worldcover_request_sidecars": [
            {"path": item["path"].relative_to(ROOT).as_posix(),
             "sha256": item["sha256"]}
            for item in gold["worldcover_sidecars"]
        ],
    }


def _integer_field(value: Any, field: str, minimum: int, maximum: int) -> int:
    if (isinstance(value, bool) or not isinstance(value, int)
            or value < minimum or value > maximum):
        raise ValueError(f"{field}_invalid")
    return value


def _strict_json_matches(actual: Any, expected: Any) -> bool:
    if isinstance(expected, dict):
        return (isinstance(actual, dict) and actual.keys() == expected.keys()
                and all(_strict_json_matches(actual[key], value)
                        for key, value in expected.items()))
    if isinstance(expected, list):
        return (isinstance(actual, list) and len(actual) == len(expected)
                and all(_strict_json_matches(left, right)
                        for left, right in zip(actual, expected)))
    return type(actual) is type(expected) and actual == expected


def _reference_value_matches(actual: Any, expected: Any) -> bool:
    """Compare one rebuilt scalar with its Parquet value without null coercion."""
    try:
        expected_missing = bool(pd.isna(expected))
    except (TypeError, ValueError):
        expected_missing = False
    if expected_missing:
        try:
            return bool(pd.isna(actual))
        except (TypeError, ValueError):
            return False
    if actual is None:
        return False
    if isinstance(expected, (pd.Timestamp, datetime)):
        try:
            expected_time = pd.Timestamp(expected)
            actual_time = pd.Timestamp(actual)
            return (expected_time.tzinfo is not None
                    and actual_time.tzinfo is not None
                    and expected_time.tz_convert("UTC")
                    == actual_time.tz_convert("UTC"))
        except (TypeError, ValueError, OverflowError):
            return False
    if hasattr(expected, "item"):
        expected = expected.item()
    if hasattr(actual, "item"):
        actual = actual.item()
    if (isinstance(expected, (int, float)) and not isinstance(expected, bool)
            and isinstance(actual, (int, float)) and not isinstance(actual, bool)):
        return float(actual) == float(expected)
    return type(actual) is type(expected) and actual == expected


class _IndependentSpatialRebuilder:
    """Recompute grid, region, and raster fields without production attach helpers."""

    def __init__(self, csv_files: list[dict[str, Any]],
                 source_info: dict[str, Any], gold: dict[str, Any],
                 gold_manifest: dict[str, Any]) -> None:
        self._stack = ExitStack()
        try:
            verified_bodies = {
                item["name"]: item["body"]
                for item in source_info["all_verified_files"]
                if isinstance(item, dict) and isinstance(item.get("name"), str)
                and item["name"].endswith(".csv")
            }
            if len(verified_bodies) != len(csv_files):
                raise ValueError("reference_independent_source_file_duplicate")
            self.coordinates: dict[str, tuple[list[float], list[float]]] = {}
            for item in csv_files:
                name = item["path"].name
                body = verified_bodies.get(name)
                if not isinstance(body, bytes):
                    raise ValueError("reference_independent_source_body_missing")
                try:
                    reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
                    headers = reader.fieldnames
                    if (not isinstance(headers, list)
                            or len(headers) != len(set(headers))
                            or not CSV_COLUMNS.issubset(set(headers))):
                        raise ValueError("reference_independent_csv_header_invalid")
                    longitudes: list[float] = []
                    latitudes: list[float] = []
                    for raw_row in reader:
                        if None in raw_row:
                            raise ValueError("reference_independent_csv_row_shape_invalid")
                        longitude = float(raw_row.get("longitude", ""))
                        latitude = float(raw_row.get("latitude", ""))
                        if (not math.isfinite(longitude) or not math.isfinite(latitude)
                                or not -180 <= longitude <= 180
                                or not -90 <= latitude <= 90):
                            raise ValueError("reference_independent_csv_coordinate_invalid")
                        longitudes.append(longitude)
                        latitudes.append(latitude)
                except (UnicodeDecodeError, csv.Error, TypeError, ValueError) as error:
                    raise ValueError(
                        f"reference_independent_csv_parse_failed:{name}"
                    ) from error
                if (len(longitudes) != item["records"]
                        or len(latitudes) != len(longitudes)
                        or len(longitudes) != len(item["frame"])):
                    raise ValueError("reference_independent_csv_row_count_mismatch")
                frame_longitudes = np.asarray(
                    item["frame"]["longitude"], dtype=np.float64,
                )
                frame_latitudes = np.asarray(
                    item["frame"]["latitude"], dtype=np.float64,
                )
                if (not np.array_equal(
                        np.asarray(longitudes, dtype=np.float64), frame_longitudes)
                        or not np.array_equal(
                            np.asarray(latitudes, dtype=np.float64), frame_latitudes)):
                    raise ValueError("reference_independent_csv_coordinate_alignment_mismatch")
                self.coordinates[name] = (longitudes, latitudes)

            grid_contract = gold_manifest.get("grid")
            if (not isinstance(grid_contract, dict)
                    or grid_contract.get("crs") != "EPSG:6933"):
                raise ValueError("reference_independent_grid_contract_invalid")
            try:
                self.origin_x = float(grid_contract["origin_x_m"])
                self.origin_y = float(grid_contract["origin_y_m"])
                self.grid_size = float(grid_contract["size_m"])
                self.forest_threshold = float(grid_contract["forest_threshold"])
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError("reference_independent_grid_contract_invalid") from error
            if (not all(math.isfinite(value) for value in (
                    self.origin_x, self.origin_y, self.grid_size,
                    self.forest_threshold))
                    or self.grid_size <= 0
                    or not 0 <= self.forest_threshold <= 1):
                raise ValueError("reference_independent_grid_contract_invalid")

            grid_path = gold["grid_path"]
            if _sha256_file(grid_path) != gold["grid_sha256"]:
                raise ValueError("reference_independent_grid_pin_mismatch")
            grid = pd.read_parquet(grid_path, columns=[
                "grid_id", "ix", "iy", "grid_origin_x_m",
                "grid_origin_y_m", "spatial_resolution_m", "forest_fraction",
            ])
            if (grid.empty or grid["grid_id"].isna().any()
                    or grid["grid_id"].duplicated().any()
                    or grid.duplicated(["ix", "iy"]).any()):
                raise ValueError("reference_independent_grid_keys_invalid")
            for column, expected in (
                ("grid_origin_x_m", self.origin_x),
                ("grid_origin_y_m", self.origin_y),
                ("spatial_resolution_m", self.grid_size),
            ):
                values = pd.to_numeric(grid[column], errors="coerce")
                if (values.isna().any() or values.nunique() != 1
                        or float(values.iloc[0]) != expected):
                    raise ValueError(
                        f"reference_independent_grid_definition_mismatch:{column}"
                    )
            self.grid_lookup: dict[tuple[int, int], tuple[str, float | None]] = {}
            for row in grid.itertuples(index=False):
                ix_value = pd.to_numeric(pd.Series([row.ix]), errors="coerce").iloc[0]
                iy_value = pd.to_numeric(pd.Series([row.iy]), errors="coerce").iloc[0]
                if (not pd.notna(ix_value) or not pd.notna(iy_value)
                        or float(ix_value) % 1 or float(iy_value) % 1):
                    raise ValueError("reference_independent_grid_index_invalid")
                fraction = row.forest_fraction
                fraction_value = None if pd.isna(fraction) else float(fraction)
                if (fraction_value is not None
                        and (not math.isfinite(fraction_value)
                             or not 0 <= fraction_value <= 1)):
                    raise ValueError("reference_independent_grid_forest_fraction_invalid")
                self.grid_lookup[(int(ix_value), int(iy_value))] = (
                    str(row.grid_id), fraction_value,
                )

            region_path = gold["study_region_path"]
            if _sha256_file(region_path) != gold["study_region_sha256"]:
                raise ValueError("reference_independent_region_pin_mismatch")
            regions = gpd.read_parquet(region_path)
            if (regions.empty or regions.geometry.isna().any()
                    or regions.crs is None):
                raise ValueError("reference_independent_region_invalid")
            if regions.crs.to_epsg() != 4326:
                regions = regions.to_crs("EPSG:4326")
            self.region_geometry = unary_union(regions.geometry.array)
            if (self.region_geometry.is_empty
                    or not self.region_geometry.is_valid):
                raise ValueError("reference_independent_region_geometry_invalid")

            tile_records = gold["spatial_context"].get("worldcover_tiles")
            if not isinstance(tile_records, list) or not tile_records:
                raise ValueError("reference_independent_worldcover_tiles_missing")
            self.tiles = []
            for tile in tile_records:
                tile_path = tile.get("path") if isinstance(tile, dict) else None
                tile_sha = tile.get("sha256") if isinstance(tile, dict) else None
                if (not isinstance(tile_path, Path)
                        or not isinstance(tile_sha, str)
                        or _sha256_file(tile_path) != tile_sha):
                    raise ValueError("reference_independent_worldcover_pin_mismatch")
                dataset = self._stack.enter_context(rasterio.open(tile_path))
                if (dataset.crs is None or dataset.crs.to_epsg() != 4326
                        or dataset.count < 1
                        or np.dtype(dataset.dtypes[0]).kind not in {"i", "u"}):
                    raise ValueError("reference_independent_worldcover_crs_or_band_invalid")
                self.tiles.append(dataset)

            self.transform = Transformer.from_crs(
                "EPSG:4326", "EPSG:6933", always_xy=True,
            )
        except BaseException:
            self._stack.close()
            raise

    def close(self) -> None:
        self._stack.close()

    def _worldcover_point(self, longitude: float, latitude: float
                           ) -> tuple[str, int | None]:
        matches: list[tuple[str, int | None]] = []
        for dataset in self.tiles:
            bounds = dataset.bounds
            if not (bounds.left <= longitude <= bounds.right
                    and bounds.bottom <= latitude <= bounds.top):
                continue
            column_value, row_value = (~dataset.transform) * (longitude, latitude)
            column, row = math.floor(column_value), math.floor(row_value)
            if not (0 <= row < dataset.height and 0 <= column < dataset.width):
                matches.append(("pixel_index_outside_selected_tile", None))
                continue
            sample = dataset.read(
                1, window=Window(column, row, 1, 1), masked=True,
            )[0, 0]
            if np.ma.is_masked(sample):
                matches.append(("nodata", None))
                continue
            class_value = int(sample)
            if ((dataset.nodata is not None and class_value == dataset.nodata)
                    or class_value == 0):
                matches.append(("nodata", None))
            elif class_value not in REFERENCE_WORLDCOVER_CLASSES:
                matches.append(("class_outside_worldcover_catalog", None))
            else:
                matches.append(("verified", class_value))
        if not matches:
            return "no_covering_tile", None
        valid_pixel_matches = [
            match for match in matches
            if match[0] != "pixel_index_outside_selected_tile"
        ]
        if not valid_pixel_matches:
            return "pixel_index_outside_selected_tile", None
        if len(set(valid_pixel_matches)) != 1:
            raise ValueError("reference_independent_worldcover_overlap_conflict")
        return valid_pixel_matches[0]

    def expected(self, source_file: str, row_number: int) -> dict[str, Any]:
        coordinates = self.coordinates.get(source_file)
        if (coordinates is None or isinstance(row_number, bool)
                or not isinstance(row_number, int)
                or row_number < 1 or row_number > len(coordinates[0])):
            raise ValueError("reference_independent_source_row_invalid")
        longitude = float(coordinates[0][row_number - 1])
        latitude = float(coordinates[1][row_number - 1])
        x, y = self.transform.transform(longitude, latitude)
        if not math.isfinite(x) or not math.isfinite(y):
            raise ValueError("reference_independent_projected_coordinate_invalid")
        ix = math.floor((x - self.origin_x) / self.grid_size)
        iy = math.floor((y - self.origin_y) / self.grid_size)
        grid_record = self.grid_lookup.get((ix, iy))
        grid_id = grid_record[0] if grid_record is not None else None
        forest_fraction = grid_record[1] if grid_record is not None else None
        forest_eligible = (
            None if forest_fraction is None
            else forest_fraction >= self.forest_threshold
        )
        inside_region = bool(self.region_geometry.covers(Point(longitude, latitude)))
        membership = "inside_study_region" if inside_region else "outside_study_region"
        if not inside_region:
            worldcover_status, worldcover_class = (
                "outside_study_region_not_sampled", None,
            )
        else:
            worldcover_status, worldcover_class = self._worldcover_point(
                longitude, latitude,
            )
        class_verified = worldcover_status == "verified"
        tree_cover_point = (
            None if not class_verified
            else worldcover_class == REFERENCE_WORLDCOVER_TREE_CLASS
        )
        if not inside_region:
            spatial_status, positive = "outside_study_region", False
        elif not class_verified:
            spatial_status, positive = f"worldcover_{worldcover_status}", None
        elif worldcover_class != REFERENCE_WORLDCOVER_TREE_CLASS:
            spatial_status, positive = "worldcover_class_not_10", False
        elif grid_id is None:
            spatial_status, positive = "no_gold_grid_cell", False
        elif forest_eligible is None:
            spatial_status, positive = "gold_cell_eligibility_unverified", None
        elif not forest_eligible:
            spatial_status, positive = "gold_cell_below_forest_threshold", False
        else:
            spatial_status, positive = "observed_positive_condition_met", True
        return {
            "grid_id": grid_id,
            "grid_assignment_status": (
                "grid_cell_index_match" if grid_id is not None
                else "outside_gold_grid_index"
            ),
            "grid_forest_fraction": forest_fraction,
            "gold_forest_cell_eligible": forest_eligible,
            "study_region_membership": membership,
            "study_region_membership_verified": True,
            "worldcover_point_class": worldcover_class,
            "worldcover_point_class_status": worldcover_status,
            "worldcover_point_class_verified": class_verified,
            "worldcover_tree_cover_point": tree_cover_point,
            "gold_spatial_observation_status": spatial_status,
            "gold_spatial_positive_observation_criteria_met": positive,
        }


def _reference_artifact_counts(
    parquet_path: Path,
    expected_rows: int,
    source_batch: dict[str, Any],
    source_info: dict[str, Any],
    expected_observations: pd.DataFrame,
    spatial_rebuilder: _IndependentSpatialRebuilder,
) -> tuple[dict[str, Any], dict[str, int]]:
    try:
        before_path = parquet_path.lstat()
    except OSError as error:
        raise ValueError("reference_parquet_unavailable") from error
    if (_path_has_reparse_point(parquet_path)
            or not stat.S_ISREG(before_path.st_mode)):
        raise ValueError("reference_parquet_path_invalid")
    parquet_file = pq.ParquetFile(parquet_path)
    metadata = parquet_file.metadata
    if (metadata is None or metadata.num_rows != expected_rows
            or metadata.num_rows > MAX_SOURCE_ROWS
            or metadata.num_columns != len(REFERENCE_OUTPUT_COLUMNS_V1)
            or metadata.num_row_groups < 1
            or metadata.num_row_groups > MAX_REFERENCE_ROW_GROUPS):
        raise ValueError("reference_parquet_metadata_mismatch")
    uncompressed_bytes = sum(
        metadata.row_group(row_group).column(column).total_uncompressed_size
        for row_group in range(metadata.num_row_groups)
        for column in range(metadata.num_columns)
    )
    if uncompressed_bytes > MAX_REFERENCE_UNCOMPRESSED_BYTES:
        raise ValueError("reference_parquet_uncompressed_byte_limit_exceeded")
    schema = parquet_file.schema_arrow
    if schema.names != REFERENCE_OUTPUT_COLUMNS_V1:
        raise ValueError("reference_parquet_schema_columns_mismatch")
    actual_types = {field.name: str(field.type) for field in schema}
    if actual_types != REFERENCE_OUTPUT_TYPES_V1:
        raise ValueError("reference_parquet_schema_types_mismatch")
    if "label_detection_any" in schema.names:
        raise ValueError("reference_parquet_target_label_column_forbidden")
    if (len(expected_observations) != expected_rows
            or list(expected_observations.columns) != REFERENCE_OUTPUT_COLUMNS_V1):
        raise ValueError("reference_rebuild_row_count_or_schema_mismatch")

    expected_positions: dict[tuple[str, int], int] = {}
    expected_source_files = expected_observations["source_file"].tolist()
    expected_row_numbers = expected_observations[
        "source_file_data_row_number"
    ].tolist()
    for position, (source_file, row_number) in enumerate(
            zip(expected_source_files, expected_row_numbers)):
        if (not isinstance(source_file, str) or not source_file
                or isinstance(row_number, bool) or not isinstance(row_number, int)
                or row_number < 1
                or (source_file, row_number) in expected_positions):
            raise ValueError("reference_rebuild_source_row_key_invalid")
        expected_positions[(source_file, row_number)] = position
    expected_values = {
        column: expected_observations[column].array
        for column in REFERENCE_OUTPUT_COLUMNS_V1
    }

    declared_files = {
        item["name"]: item for item in source_info["all_verified_files"]
        if item["name"].endswith(".csv")
    }
    row_counts: dict[str, int] = {}
    row_numbers: dict[str, set[int]] = {}
    ids: set[str] = set()
    sensors: dict[str, int] = {}
    dates: dict[str, int] = {}
    grid_status: dict[str, int] = {}
    region_status: dict[str, int] = {}
    worldcover_status: dict[str, int] = {}
    spatial_status: dict[str, int] = {}
    positive_grid_ids: set[str] = set()
    positives = 0
    rows = 0
    columns = REFERENCE_OUTPUT_COLUMNS_V1

    def increment(target: dict[str, int], key: Any) -> None:
        label = "None" if key is None else str(key)
        target[label] = target.get(label, 0) + 1

    value_parity_rows = 0
    spatial_recomputation_rows = 0
    for batch in parquet_file.iter_batches(batch_size=4096, columns=columns):
        values = batch.to_pydict()
        batch_size = len(values["source_observation_id"])
        rows += batch_size
        for index in range(batch_size):
            source_file = values["source_file"][index]
            source = declared_files.get(source_file)
            row_number = values["source_file_data_row_number"][index]
            source_sha = values["source_file_sha256"][index]
            source_entry = source.get("manifest_entry", {}) if source else {}
            source_sensor = source_entry.get("params", {}).get("sensor")
            source_records = source_entry.get("records")
            if (source is None or source_sha != source["sha256"]
                    or values["source_batch_id"][index] != source_batch["batch_id"]
                    or values["source_batch_manifest_sha256"][index]
                    != source_batch["manifest_sha256"]
                    or values["source_product"][index] != source_sensor
                    or isinstance(row_number, bool) or not isinstance(row_number, int)
                    or row_number < 1 or row_number > source_records):
                raise ValueError("reference_observation_source_provenance_mismatch")
            expected_position = expected_positions.get((source_file, row_number))
            if expected_position is None:
                raise ValueError("reference_observation_rebuild_key_missing")
            for column in columns:
                if not _reference_value_matches(
                        values[column][index], expected_values[column][expected_position]):
                    raise ValueError(
                        f"reference_observation_rebuild_value_mismatch:{column}"
                    )
            value_parity_rows += 1
            independent_spatial = spatial_rebuilder.expected(
                source_file, row_number,
            )
            for column in INDEPENDENT_SPATIAL_COLUMNS:
                if not _reference_value_matches(
                        values[column][index], independent_spatial[column]):
                    raise ValueError(
                        f"reference_observation_independent_spatial_mismatch:{column}"
                    )
            spatial_recomputation_rows += 1
            expected_id = hashlib.sha256(
                f"{source_sha}\n{row_number}".encode("utf-8")
            ).hexdigest()
            source_id = values["source_observation_id"][index]
            if (not isinstance(source_id, str) or source_id != expected_id
                    or source_id in ids):
                raise ValueError("reference_observation_identity_invalid")
            ids.add(source_id)
            row_numbers.setdefault(source_file, set()).add(row_number)
            row_counts[source_file] = row_counts.get(source_file, 0) + 1

            if (values["observation_record_type"][index]
                    != "retrospective_nrt_hotspot_detection"
                    or values["label_assigned"][index] is not False
                    or values["training_ready"][index] is not False):
                raise ValueError("reference_observation_readiness_flag_invalid")
            if values["gold_spatial_positive_observation_criteria_met"][index] is True:
                grid_id = values["grid_id"][index]
                if not isinstance(grid_id, str) or not grid_id:
                    raise ValueError("reference_positive_spatial_grid_missing")
                positives += 1
                positive_grid_ids.add(grid_id)

            increment(sensors, values["source_product"][index])
            increment(dates, str(values["acq_date"][index])[:10])
            increment(grid_status, values["grid_assignment_status"][index])
            increment(region_status, values["study_region_membership"][index])
            increment(worldcover_status,
                      values["worldcover_point_class_status"][index])
            increment(spatial_status,
                      values["gold_spatial_observation_status"][index])

    if rows != expected_rows or len(ids) != expected_rows:
        raise ValueError("reference_parquet_row_or_identity_count_mismatch")
    for name, source in declared_files.items():
        expected_file_rows = source["manifest_entry"]["records"]
        if (row_counts.get(name, 0) != expected_file_rows
                or len(row_numbers.get(name, set())) != expected_file_rows):
            raise ValueError("reference_parquet_source_file_coverage_mismatch")
    after_path = parquet_path.lstat()
    if (_file_signature(before_path) != _file_signature(after_path)
            or _path_has_reparse_point(parquet_path)):
        raise ValueError("reference_parquet_changed_during_scan")

    counts = {
        "observation_rows": rows,
        "unique_source_observation_ids": len(ids),
        "sensors": dict(sorted(sensors.items())),
        "acquisition_dates": dict(sorted(dates.items())),
        "grid_assignment_status": dict(sorted(grid_status.items())),
        "study_region_membership": dict(sorted(region_status.items())),
        "worldcover_point_class_status": dict(sorted(worldcover_status.items())),
        "gold_spatial_observation_status": dict(sorted(spatial_status.items())),
        "observations_meeting_gold_spatial_positive_conditions": positives,
        "distinct_grid_cells_with_matching_observations": len(positive_grid_ids),
    }
    return counts, {
        "source_row_value_parity_rows": value_parity_rows,
        "spatial_predicate_recomputed_rows": spatial_recomputation_rows,
    }


def verify_inventory(inventory_id: str) -> dict[str, Any]:
    """Recheck one local retrospective inventory without writing or promoting it."""
    result: dict[str, Any] = {
        "status": "blocked",
        "verification_scope": (
            "local_pinned_source_shared_row_rebuild_and_independent_spatial_recheck"
        ),
        "inventory_id": inventory_id if isinstance(inventory_id, str) else None,
        "artifact_integrity": "unverified",
        "source_lineage": "unverified",
        "bronze_source_integrity": "unverified",
        "gold_reference_integrity": "unverified",
        "source_row_value_parity": "not_checked",
        "source_row_value_parity_rows": 0,
        "parity_rebuild_method": "not_run",
        "parity_null_semantics": "not_run",
        "spatial_predicate_recomputed": False,
        "spatial_predicate_independently_recomputed": False,
        "spatial_predicate_recomputed_rows": 0,
        "spatial_predicate_recomputation_method": "not_run",
        "independent_spatial_columns": [],
        "independent_coordinate_source": "not_run",
        "artifact_role": "retrospective_nrt_observation_inventory_with_positive_spatial_flags",
        "source_authenticity_cryptographically_verified": False,
        "label_assigned": False,
        "label_maturity_status": "unverified",
        "observation_opportunity_status": "unverified",
        "training_ready": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "writes_performed": False,
        "promotion_performed": False,
    }
    try:
        inventory_id = _safe_id(inventory_id, "inventory_id")
        reference_root = _validated_reference_root()
        if not reference_root.is_dir():
            raise FileNotFoundError("reference_inventory_root_missing")
        inventory_dir = _assert_repo_path(
            reference_root / inventory_id, reference_root,
            "reference_inventory_directory",
        )
        if not inventory_dir.is_dir():
            raise ValueError("reference_inventory_directory_invalid")
        children = []
        for child in inventory_dir.iterdir():
            if len(children) >= 2:
                raise ValueError("reference_inventory_layout_mismatch")
            children.append(child)
        if (len(children) != 2
                or {item.name for item in children}
                != {"manifest.json", "observations.parquet"}):
            raise ValueError("reference_inventory_layout_mismatch")
        for child in children:
            _assert_repo_path(child, reference_root, "reference_inventory_file")

        manifest_path = inventory_dir / "manifest.json"
        manifest_body = _read_stable_inventory_manifest(manifest_path)
        manifest = _parse_reference_manifest(manifest_body)
        if (type(manifest.get("schema_version")) is not int
                or manifest.get("schema_version") != 1
                or manifest.get("inventory_id") != inventory_id
                or manifest.get("status") != "complete"
                or manifest.get("artifact_role")
                != "retrospective_nrt_observation_inventory_with_positive_spatial_flags"
                or manifest.get("output_readback_verified") is not True):
            raise ValueError("reference_inventory_manifest_contract_mismatch")
        for field in (
            "label_assigned", "training_ready", "provider_requests_performed",
            "trainer_invoked", "source_modified",
            "source_authenticity_cryptographically_verified",
        ):
            if manifest.get(field) is not False:
                raise ValueError(f"reference_inventory_safety_flag_invalid:{field}")
        for field in ("candidate_id", "source_vintage_id", "outcome_snapshot_id",
                      "label_detection_any"):
            if field not in manifest or manifest.get(field) is not None:
                raise ValueError(f"reference_inventory_label_link_forbidden:{field}")
        if (manifest.get("label_maturity_status") != "unverified"
                or manifest.get("observation_opportunity_status") != "unverified"):
            raise ValueError("reference_inventory_maturity_or_opportunity_invalid")

        source_batch = manifest.get("source_batch")
        if not isinstance(source_batch, dict):
            raise ValueError("reference_inventory_source_batch_missing")
        source_manifest_value = source_batch.get("manifest_path")
        if (not isinstance(source_manifest_value, str)
                or "\\" in source_manifest_value or ":" in source_manifest_value):
            raise ValueError("reference_inventory_source_manifest_path_invalid")
        source_relative = PurePosixPath(source_manifest_value)
        if (source_relative.is_absolute()
                or any(part in {"", ".", ".."} for part in source_relative.parts)
                or not source_relative.as_posix().startswith("data/bronze/NASA_FIRMS/")):
            raise ValueError("reference_inventory_source_manifest_path_invalid")
        source_manifest_path = _assert_repo_path(
            ROOT.joinpath(*source_relative.parts), BRONZE_ROOT,
            "reference_source_manifest",
        )
        source_manifest_path, batch_dir, batch_manifest, source_manifest_sha256 = (
            _resolve_input_manifest(str(source_manifest_path))
        )
        if (source_batch.get("manifest_sha256") != source_manifest_sha256
                or source_batch.get("batch_id") != batch_manifest.get("batch_id")
                or source_batch.get("source") != "NASA_FIRMS"
                or source_batch.get("is_synthetic") is not False):
            raise ValueError("reference_inventory_source_manifest_pin_mismatch")
        for entry in batch_manifest.get("files", []):
            if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                _assert_repo_path(
                    batch_dir / entry["name"], BRONZE_ROOT,
                    "reference_source_file",
                )
        csv_files, source_info = _validate_batch_inventory(batch_dir, batch_manifest)
        expected_source = _expected_source_batch(
            source_manifest_path, batch_manifest, source_manifest_sha256, source_info,
        )
        if not _strict_json_matches(source_batch, expected_source):
            raise ValueError("reference_inventory_source_batch_summary_mismatch")
        result["bronze_source_integrity"] = "verified_against_local_manifest_pins"

        gold_reference = manifest.get("gold_reference")
        if not isinstance(gold_reference, dict):
            raise ValueError("reference_inventory_gold_reference_missing")
        gold_run_id = _safe_id(gold_reference.get("gold_run_id"), "gold_run_id")
        if _inventory_id(str(source_batch["batch_id"]), gold_run_id) != inventory_id:
            raise ValueError("reference_inventory_id_mismatch")
        gold_manifest_path = ROOT / "data" / "wildfire_risk" / gold_run_id / "manifest.json"
        _assert_repo_path(gold_manifest_path, ROOT, "reference_gold_manifest")
        gold, gold_manifest = _load_gold(gold_run_id)
        if not _strict_json_matches(
                gold_reference, _expected_gold_reference(gold)):
            raise ValueError("reference_inventory_gold_pin_mismatch")
        result["gold_reference_integrity"] = "verified_against_local_pins"
        result["source_lineage"] = "local_bronze_and_gold_manifest_pins_verified"

        artifact = manifest.get("output_artifact")
        if not isinstance(artifact, dict) or artifact.get("name") != "observations.parquet":
            raise ValueError("reference_inventory_artifact_path_invalid")
        expected_rows = _integer_field(
            artifact.get("rows"), "reference_inventory_rows", 1, MAX_SOURCE_ROWS,
        )
        expected_bytes = _integer_field(
            artifact.get("bytes"), "reference_inventory_bytes", 1,
            MAX_REFERENCE_OUTPUT_BYTES,
        )
        expected_sha256 = artifact.get("sha256")
        if (not isinstance(expected_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256)):
            raise ValueError("reference_inventory_sha256_invalid")
        declared_columns = artifact.get("schema_columns")
        if declared_columns != REFERENCE_OUTPUT_COLUMNS_V1:
            raise ValueError("reference_inventory_declared_schema_unsupported")

        parquet_path = inventory_dir / "observations.parquet"
        actual_sha256, actual_bytes = _stable_sha256(
            parquet_path, MAX_REFERENCE_OUTPUT_BYTES, "reference_inventory_parquet",
        )
        if actual_bytes != expected_bytes or actual_sha256 != expected_sha256:
            raise ValueError("reference_inventory_parquet_hash_or_size_mismatch")
        if (_path_has_reparse_point(parquet_path)
                or _path_has_reparse_point(inventory_dir)):
            raise ValueError("reference_inventory_changed_during_verification")
        expected_observations, _rebuilt_counts = _build_inventory(
            source_manifest_sha256, batch_manifest, csv_files, source_info, gold,
        )
        spatial_rebuilder = _IndependentSpatialRebuilder(
            csv_files, source_info, gold, gold_manifest,
        )
        try:
            actual_counts, parity_counts = _reference_artifact_counts(
                parquet_path, expected_rows, source_batch, source_info,
                expected_observations, spatial_rebuilder,
            )
        finally:
            spatial_rebuilder.close()
        if not _strict_json_matches(manifest.get("counts"), actual_counts):
            raise ValueError("reference_inventory_count_summary_mismatch")
        final_sha256, final_bytes = _stable_sha256(
            parquet_path, MAX_REFERENCE_OUTPUT_BYTES, "reference_inventory_parquet",
        )
        if (final_sha256 != expected_sha256 or final_bytes != expected_bytes):
            raise ValueError("reference_inventory_changed_during_verification")
        if _read_stable_inventory_manifest(manifest_path) != manifest_body:
            raise ValueError("reference_manifest_changed_during_verification")
        final_children = []
        for child in inventory_dir.iterdir():
            if len(final_children) >= 2:
                raise ValueError("reference_inventory_changed_during_verification")
            final_children.append(child)
        if ({item.name for item in final_children}
                != {"manifest.json", "observations.parquet"}
                or any(_path_has_reparse_point(item) for item in final_children)):
            raise ValueError("reference_inventory_changed_during_verification")
        result.update({
            "status": "integrity_verified",
            "artifact_integrity": (
                "verified_hash_schema_counts_source_rows_and_spatial_rebuild"
            ),
            "source_lineage": "local_bronze_and_gold_manifest_pins_verified",
            "source_row_value_parity": (
                "verified_against_pinned_local_rebuild"
            ),
            "source_row_value_parity_rows": parity_counts[
                "source_row_value_parity_rows"
            ],
            "parity_rebuild_method": "shared_inventory_builder",
            "parity_null_semantics": "null_and_nan_are_equivalent",
            "spatial_predicate_recomputed": True,
            "spatial_predicate_independently_recomputed": True,
            "spatial_predicate_recomputed_rows": parity_counts[
                "spatial_predicate_recomputed_rows"
            ],
            "spatial_predicate_recomputation_method": (
                "raw_bronze_dictreader_and_independent_grid_region_raster_math"
            ),
            "independent_spatial_columns": list(INDEPENDENT_SPATIAL_COLUMNS),
            "independent_coordinate_source": "verified_bronze_csv_bytes_via_dictreader",
            "output_rows": expected_rows,
            "output_bytes": expected_bytes,
            "output_sha256": expected_sha256,
            "stored_spatial_positive_flag_rows": actual_counts[
                "observations_meeting_gold_spatial_positive_conditions"
            ],
            "distinct_cells_with_stored_spatial_positive_flag": actual_counts[
                "distinct_grid_cells_with_matching_observations"
            ],
            "inspection_snapshot_atomic": False,
        })
    except FileNotFoundError as error:
        result["error"] = str(error) or "reference_inventory_file_missing"
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        result["error"] = str(error)[:240]
    return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Build an offline retrospective FIRMS NRT observation inventory."
    )
    parser.add_argument(
        "--manifest", default=str(DEFAULT_MANIFEST_PATH),
        help="Local NASA FIRMS Bronze batch manifest (must be inside the repository).",
    )
    parser.add_argument("--gold-run-id", default=DEFAULT_GOLD_RUN_ID)
    parser.add_argument(
        "--execute", action="store_true",
        help="Write a new derived inventory under data/wildfire_reference_imports.",
    )
    args = parser.parse_args()
    try:
        result = build(args.manifest, args.gold_run_id, args.execute)
    except KeyboardInterrupt as error:
        print(json.dumps({
            "status": "interrupted",
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", False)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", False)
            ),
        }, ensure_ascii=False, indent=2), file=sys.stderr)
        return 130
    except (FileNotFoundError, FileExistsError, OSError, ValueError, KeyError,
            TypeError) as error:
        print(json.dumps({
            "status": "blocked",
            "error": str(error),
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", False)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", False)
            ),
        }, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
