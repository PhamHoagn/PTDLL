"""Archive a point-in-time weather forecast and FIRMS availability snapshot.

The collector is opt-in: its default mode only prints a plan. Executed archives
are immutable folders under data/wildfire_refresh/operational_sources/.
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
import time
import uuid
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import dotenv_values

from bounded_download import download as bounded_download
import wildfire_operational_catalog as operational_catalog


UTC = timezone.utc
ROOT = Path(__file__).resolve().parent
DEFAULT_GOLD_RUN_ID = "risk_2022_2025_20261030T183240Z_762904c1"
ARCHIVE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_sources"
CATALOG_DB_PATH = (
    ROOT / "data" / "wildfire_refresh" / "operational_cycles"
    / "operational_catalog.sqlite3"
)
WEATHER_ENDPOINT = "https://single-runs-api.open-meteo.com/v1/forecast"
FIRMS_AVAILABILITY_TEMPLATE = (
    "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all"
)
WEATHER_MODEL = "ecmwf_ifs"
WEATHER_MAX_ATTEMPTS = 3
WEATHER_VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)
WEATHER_COLUMNS = {
    "temperature_2m": "temperature_2m_c",
    "relative_humidity_2m": "relative_humidity_2m_pct",
    "precipitation": "precipitation_mm",
    "wind_speed_10m": "wind_speed_10m_ms",
}
EXPECTED_UNITS = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "wind_speed_10m": "m/s",
}
TARGET_HOURS = 24
MAX_POINTS_PER_REQUEST = 50
MAX_GRID_SNAP_DISTANCE_KM = 20.0


def parse_utc(value: str, field: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field}_invalid_iso8601") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.astimezone(UTC)


def parse_provider_hour(value: str, offset_seconds: int) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as error:
        raise ValueError("forecast_valid_time_invalid_iso8601") from error
    if parsed.tzinfo is None:
        if offset_seconds != 0:
            raise ValueError("open_meteo_naive_time_with_non_utc_offset")
        parsed = parsed.replace(tzinfo=UTC)
    if parsed.utcoffset() != timedelta(seconds=offset_seconds):
        raise ValueError("open_meteo_time_offset_mismatch")
    return parsed.astimezone(UTC)


def validate_times(issue_time: datetime, run_time: datetime, forecast_hours: int) -> None:
    if issue_time.minute or issue_time.second or issue_time.microsecond:
        raise ValueError("issue_time_must_be_hour_aligned_utc")
    if run_time.minute or run_time.second or run_time.microsecond:
        raise ValueError("weather_run_time_must_be_hour_aligned_utc")
    if run_time.hour not in {0, 6, 12, 18}:
        raise ValueError("ecmwf_ifs_run_hour_must_be_00_06_12_or_18_utc")
    if issue_time <= run_time:
        raise ValueError("issue_time_must_follow_weather_run_initialization")
    if not 24 <= forecast_hours <= 240:
        raise ValueError("forecast_hours_out_of_supported_range")
    if issue_time + timedelta(hours=TARGET_HOURS) > run_time + timedelta(hours=forecast_hours):
        raise ValueError("forecast_horizon_does_not_cover_target_window")


def safe_run_id(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", value):
        raise ValueError("invalid_gold_run_id")
    return value


def load_weather_points(gold_run_id: str) -> tuple[pd.DataFrame, Path, str]:
    run_dir = ROOT / "data" / "wildfire_risk" / safe_run_id(gold_run_id)
    path = run_dir / "silver" / "era5_daily.parquet"
    if not path.is_file():
        raise FileNotFoundError("gold_weather_reference_not_found")
    frame = pd.read_parquet(path, columns=["weather_grid_id", "requested_lat", "requested_lon"])
    if frame.empty or frame["weather_grid_id"].isna().any():
        raise ValueError("gold_weather_reference_empty_or_missing_id")
    frame["requested_lat"] = pd.to_numeric(frame["requested_lat"], errors="raise")
    frame["requested_lon"] = pd.to_numeric(frame["requested_lon"], errors="raise")
    if (not frame["requested_lat"].between(-90, 90).all()
            or not frame["requested_lon"].between(-180, 180).all()):
        raise ValueError("gold_weather_reference_coordinates_invalid")
    unique = frame.drop_duplicates().sort_values("weather_grid_id").reset_index(drop=True)
    if unique["weather_grid_id"].duplicated().any():
        raise ValueError("gold_weather_reference_grid_id_coordinate_conflict")
    if len(unique) > MAX_POINTS_PER_REQUEST:
        raise ValueError("weather_reference_exceeds_single_request_point_limit")
    return unique, path, sha256_file(path)


def gold_reference_pins(gold_run_id: str, points_path: Path,
                        points_sha256: str) -> dict[str, str]:
    gold_dir = ROOT / "data" / "wildfire_risk" / safe_run_id(gold_run_id)
    manifest_path = gold_dir / "manifest.json"
    try:
        gold_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError("gold_manifest_unreadable") from error
    if (not isinstance(gold_manifest, dict) or gold_manifest.get("status") != "complete"
            or gold_manifest.get("run_id") != gold_run_id):
        raise ValueError("gold_manifest_not_complete")

    grid_path = gold_dir / "gold" / "grid_5000m.parquet"
    if not grid_path.is_file() or not points_path.is_file():
        raise FileNotFoundError("gold_reference_artifact_missing")
    outputs = gold_manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("gold_manifest_output_inventory_missing")

    def verify_output(path: Path, expected_sha256: str) -> None:
        relative_name = path.relative_to(ROOT).as_posix().casefold()
        matches = [item for item in outputs if isinstance(item, dict)
                   and isinstance(item.get("name"), str)
                   and Path(item["name"]).as_posix().casefold() == relative_name]
        if len(matches) != 1:
            raise ValueError("gold_reference_output_inventory_mismatch")
        entry = matches[0]
        if (entry.get("sha256") != expected_sha256
                or entry.get("bytes") != path.stat().st_size
                or sha256_file(path) != expected_sha256):
            raise ValueError("gold_reference_output_integrity_mismatch")

    grid_sha256 = sha256_file(grid_path)
    verify_output(points_path, points_sha256)
    verify_output(grid_path, grid_sha256)
    return {
        "gold_manifest_sha256": sha256_file(manifest_path),
        "grid_path": grid_path.relative_to(ROOT).as_posix(),
        "grid_sha256": grid_sha256,
    }


def sha256_bytes(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def canonical_fingerprint(url: str, parameters: dict[str, Any]) -> str:
    payload = json.dumps({"url": url, "parameters": parameters}, sort_keys=True,
                         separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return sha256_bytes(payload)


def _capture_identity(
    issue_time: datetime, run_time: datetime, forecast_hours: int,
    gold_run_id: str, points_sha256: str, gold_pins: dict[str, str],
    weather_parameter_fingerprint: str,
) -> dict[str, Any]:
    def canonical_utc(value: datetime) -> str:
        return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")

    return {
        "issue_time_utc": canonical_utc(issue_time),
        "run_time_utc": canonical_utc(run_time),
        "forecast_hours_requested": forecast_hours,
        "weather_model": WEATHER_MODEL,
        "gold_run_id": gold_run_id,
        "weather_reference_sha256": points_sha256.lower(),
        "gold_manifest_sha256": gold_pins["gold_manifest_sha256"].lower(),
        "grid_path": gold_pins["grid_path"],
        "grid_sha256": gold_pins["grid_sha256"].lower(),
        "weather_parameter_fingerprint": weather_parameter_fingerprint.lower(),
        "firms_availability_endpoint_template": FIRMS_AVAILABILITY_TEMPLATE,
    }


def _capture_identity_check(
    target_end: datetime, candidate: dict[str, Any], capture_key: str,
) -> dict[str, Any]:
    try:
        scan = operational_catalog.read_source_archives_by_target_end(
            target_end, root=ROOT, db_path=CATALOG_DB_PATH, source_root=ARCHIVE_ROOT,
            capture_identity=candidate,
        )
    except Exception as error:
        return {
            "status": "unavailable", "target_end_utc": target_end.isoformat(),
            "prior_count": None, "blockers": ["source_capture_identity_catalog_unavailable"],
            "error_type": type(error).__name__,
        }

    if scan.get("status") == "catalog_missing":
        return {
            "status": "ready", "target_end_utc": target_end.isoformat(),
            "prior_count": 0, "duplicate_archive_ids": [], "blockers": [],
        }
    if scan.get("status") != "ready":
        return {
            "status": "stale", "target_end_utc": target_end.isoformat(),
            "prior_count": scan.get("matching_count", scan.get("count")),
            "issues": scan.get("issues", [])[:20],
            "blockers": ["source_capture_identity_catalog_backfill_or_reconciliation_required"],
        }
    if scan.get("truncated") is True:
        return {
            "status": "truncated", "target_end_utc": target_end.isoformat(),
            "prior_count": scan.get("matching_count", scan.get("count")),
            "blockers": ["source_capture_identity_scan_truncated"],
        }

    blockers: list[str] = []
    duplicate_ids: list[str] = []
    ambiguous_ids: list[str] = []
    refresh_ids: list[str] = []
    core_fields = operational_catalog.CAPTURE_CORE_FIELDS
    for row in scan.get("rows", []):
        if not isinstance(row, dict):
            blockers.append("source_capture_identity_catalog_record_invalid")
            continue
        prior = row.get("capture_identity")
        if not isinstance(prior, dict):
            ambiguous_ids.append(str(row.get("archive_id", "")))
            continue
        if prior.get("capture_key_sha256") == capture_key:
            duplicate_ids.append(str(row.get("archive_id", "")))
        elif prior.get("core_complete") is True and all(
            prior.get(field) == candidate.get(field) for field in core_fields
        ):
            refresh_ids.append(str(row.get("archive_id", "")))
        elif (prior.get("capture_key_sha256") is None
              and prior.get("core_complete") is not True):
            ambiguous_ids.append(str(row.get("archive_id", "")))
    if duplicate_ids:
        blockers.extend(f"source_archive_capture_already_exists:{item}" for item in duplicate_ids)
    if refresh_ids:
        blockers.extend(
            f"source_archive_capture_requires_explicit_refresh:{item}" for item in refresh_ids
        )
    if ambiguous_ids:
        blockers.extend(
            f"source_archive_legacy_identity_ambiguous:{item}" for item in ambiguous_ids
        )
    return {
        "status": "blocked" if blockers else "ready",
        "target_end_utc": target_end.isoformat(),
        "prior_count": scan.get("matching_count", scan.get("count")),
        "duplicate_archive_ids": duplicate_ids,
        "ambiguous_legacy_archive_ids": ambiguous_ids,
        "same_core_archive_ids": refresh_ids,
        "blockers": blockers,
    }


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius_km = 6371.0088
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    a = (math.sin(delta_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2)
         * math.sin(delta_lambda / 2) ** 2)
    return 2 * radius_km * math.asin(min(1.0, math.sqrt(a)))


def verify_response_location(index: int, source_lat: float,
                            source_lon: float, requested_points: list[dict[str, Any]]) -> float:
    distances = [haversine_km(float(candidate["requested_lat"]),
                              float(candidate["requested_lon"]), source_lat, source_lon)
                 for candidate in requested_points]
    nearest_index = min(range(len(distances)), key=distances.__getitem__)
    nearest_distances = sorted(distances)
    if (nearest_index != index or distances[index] > MAX_GRID_SNAP_DISTANCE_KM
            or (len(nearest_distances) > 1
                and nearest_distances[1] - nearest_distances[0] < 0.25)):
        raise ValueError("open_meteo_response_order_or_grid_location_mismatch")
    return distances[index]


def parse_availability(body: bytes) -> list[dict[str, str]]:
    try:
        reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
        if not {"data_id", "min_date", "max_date"} <= set(reader.fieldnames or []):
            raise ValueError("firms_availability_schema_missing_columns")
        rows = []
        seen_data_ids: set[str] = set()
        for row in reader:
            data_id = (row.get("data_id") or "").strip()
            min_date = (row.get("min_date") or "").strip()
            max_date = (row.get("max_date") or "").strip()
            if not data_id:
                raise ValueError("firms_availability_empty_data_id")
            if data_id in seen_data_ids:
                raise ValueError("firms_availability_duplicate_data_id")
            seen_data_ids.add(data_id)
            if bool(min_date) != bool(max_date):
                raise ValueError("firms_availability_incomplete_date_range")
            for label, value in (("min_date", min_date), ("max_date", max_date)):
                if value:
                    datetime.strptime(value, "%Y-%m-%d")
            if min_date and min_date > max_date:
                raise ValueError("firms_availability_reversed_date_range")
            rows.append({"data_id": data_id, "min_date": min_date, "max_date": max_date})
        if not rows:
            raise ValueError("firms_availability_empty_response")
        return rows
    except UnicodeDecodeError as error:
        raise ValueError("firms_availability_not_utf8") from error


def parse_hourly_payload(
    payload: Any,
    points: pd.DataFrame,
    issue_time: datetime,
    run_time: datetime,
    retrieved_at: datetime,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    items = payload if isinstance(payload, list) else [payload]
    if len(items) != len(points):
        raise ValueError("open_meteo_location_count_mismatch")
    issue_end = issue_time + timedelta(hours=TARGET_HOURS)
    records: list[dict[str, Any]] = []
    unit_sets: list[dict[str, str]] = []
    response_models: list[str | None] = []
    model_echoes_match = True
    point_records = points.to_dict("records")
    for index, (source, point) in enumerate(zip(items, point_records)):
        if not isinstance(source, dict) or source.get("error"):
            raise ValueError("open_meteo_location_error")
        hourly = source.get("hourly")
        units = source.get("hourly_units")
        if not isinstance(hourly, dict) or not isinstance(units, dict):
            raise ValueError("open_meteo_hourly_payload_missing")
        times_raw = hourly.get("time")
        if not isinstance(times_raw, list) or not times_raw:
            raise ValueError("open_meteo_hourly_times_missing")
        offset = source.get("utc_offset_seconds", 0)
        if int(offset) != 0:
            raise ValueError("open_meteo_response_not_utc")
        try:
            source_lat = float(source["latitude"])
            source_lon = float(source["longitude"])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("open_meteo_returned_coordinates_missing") from error
        if not (-90 <= source_lat <= 90 and -180 <= source_lon <= 180):
            raise ValueError("open_meteo_returned_coordinates_invalid")
        times = [parse_provider_hour(str(value), int(offset)) for value in times_raw]
        if times != sorted(set(times)):
            raise ValueError("open_meteo_forecast_times_not_unique_sorted")
        if not times or times[0] != run_time:
            raise ValueError("open_meteo_response_run_initialization_mismatch")
        response_model = source.get("model")
        normalized_model = str(response_model).strip().lower() if response_model is not None else None
        if normalized_model is not None and normalized_model != WEATHER_MODEL:
            raise ValueError("open_meteo_response_model_mismatch")
        if normalized_model is None:
            model_echoes_match = False
        point_distance_km = verify_response_location(
            index, source_lat, source_lon, point_records
        )
        for variable in WEATHER_VARIABLES:
            values = hourly.get(variable)
            if not isinstance(values, list) or len(values) != len(times):
                raise ValueError("open_meteo_hourly_variable_length_mismatch")
            if units.get(variable) != EXPECTED_UNITS[variable]:
                raise ValueError("open_meteo_hourly_units_mismatch")
        target_indices = [i for i, valid_time in enumerate(times)
                          if issue_time <= valid_time < issue_end]
        if len(target_indices) != TARGET_HOURS:
            raise ValueError("open_meteo_target_window_not_24_hourly_rows")
        target_times = [times[index] for index in target_indices]
        expected_target_times = [issue_time + timedelta(hours=hour)
                                 for hour in range(TARGET_HOURS)]
        if target_times != expected_target_times:
            raise ValueError("open_meteo_target_window_not_contiguous_hourly")
        for index in target_indices:
            row: dict[str, Any] = {
                "weather_grid_id": str(point["weather_grid_id"]),
                "requested_lat": float(point["requested_lat"]),
                "requested_lon": float(point["requested_lon"]),
                "source_lat": source_lat,
                "source_lon": source_lon,
                "source_grid_distance_km": point_distance_km,
                "weather_run_time_utc": run_time.isoformat(),
                "issue_time_utc": issue_time.isoformat(),
                "valid_time_utc": times[index].isoformat(),
                "available_at_utc": retrieved_at.isoformat(),
            }
            for input_name, output_name in WEATHER_COLUMNS.items():
                value = hourly[input_name][index]
                if value is None:
                    row[output_name] = None
                    continue
                try:
                    normalized_value = float(value)
                except (TypeError, ValueError) as error:
                    raise ValueError("open_meteo_hourly_value_not_numeric") from error
                if not math.isfinite(normalized_value):
                    raise ValueError("open_meteo_hourly_value_not_finite")
                row[output_name] = normalized_value
            records.append(row)
        unit_sets.append({name: str(units[name]) for name in WEATHER_VARIABLES})
        response_models.append(normalized_model)
    frame = pd.DataFrame.from_records(records)
    expected_rows = len(points) * TARGET_HOURS
    if len(frame) != expected_rows or frame.duplicated(["weather_grid_id", "valid_time_utc"]).any():
        raise ValueError("normalized_weather_rows_invalid")
    null_counts = {column: int(frame[column].isna().sum()) for column in WEATHER_COLUMNS.values()}
    summary = {
        "locations": len(points),
        "rows": len(frame),
        "target_hours_per_location": TARGET_HOURS,
        "core_null_counts": null_counts,
        "core_values_complete": not any(null_counts.values()),
        "units_by_location": unit_sets,
        "response_models": sorted({value for value in response_models if value}),
        "model_identity_verified_by_response": model_echoes_match,
        "response_first_valid_time_matches_requested_run_time": True,
        "model_selection_evidence": (
            "explicit models request parameter; any provider model echo must match; "
            "missing echo is not independent response verification"
        ),
        "weather_input_locally_complete_and_received_by_issue_time": (
            retrieved_at <= issue_time and not any(null_counts.values())
        ),
        "availability_method": "first_successful_local_response_received_at_utc",
        "provider_publication_time_verified": False,
    }
    return frame, summary


def write_bytes_atomic(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    with temporary.open("wb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    write_bytes_atomic(path, body)


def save_parquet_atomic(path: Path, frame: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    frame.to_parquet(temporary, index=False)
    temporary.replace(path)


def _retry_after_seconds(value: Any, *, now_utc: datetime | None = None) -> int:
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(str(value))
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=UTC)
            current = now_utc or datetime.now(UTC)
            seconds = math.ceil((retry_at - current).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 5
    return max(1, min(30, seconds))


def fetch_weather(params: dict[str, Any]) -> tuple[bytes, dict[str, str], datetime, int]:
    last_error = "unknown"
    for attempt in range(WEATHER_MAX_ATTEMPTS):
        try:
            response = requests.get(WEATHER_ENDPOINT, params=params, timeout=(10, 180))
            if response.status_code in {408, 425, 429} or response.status_code >= 500:
                last_error = f"http_{response.status_code}"
                if attempt + 1 < WEATHER_MAX_ATTEMPTS:
                    retry_after = response.headers.get("Retry-After", "5")
                    time.sleep(_retry_after_seconds(retry_after))
                    continue
            response.raise_for_status()
            body = response.content
            headers = {key.lower(): value for key, value in response.headers.items()
                       if key.lower() in {"date", "last-modified", "content-type"}}
            return body, headers, datetime.now(UTC), attempt + 1
        except requests.RequestException as error:
            status_code = getattr(getattr(error, "response", None), "status_code", 0)
            last_error = f"http_{status_code}" if status_code else type(error).__name__
            retryable_status = status_code in {408, 425, 429} or status_code >= 500
            retryable_transport = isinstance(error, (requests.ConnectionError, requests.Timeout))
            if (attempt + 1 < WEATHER_MAX_ATTEMPTS
                    and (retryable_status or retryable_transport)):
                time.sleep(min(30, 2 ** attempt))
                continue
            failure = RuntimeError(f"open_meteo_fetch_failed_{last_error}")
            failure.attempts = attempt + 1
            raise failure from None
    failure = RuntimeError(f"open_meteo_fetch_failed_{last_error}")
    failure.attempts = WEATHER_MAX_ATTEMPTS
    raise failure from None


def _reservation_archive_state(archive_id: Any) -> dict[str, Any]:
    """Describe a running reservation's local files without following unsafe paths."""
    empty = {
        "archive_directory_exists": None,
        "manifest_exists": False,
        "manifest_status": "unavailable",
    }
    if not isinstance(archive_id, str) or not operational_catalog.SAFE_ID_RE.fullmatch(archive_id):
        return {**empty, "manifest_status": "invalid_archive_id"}

    workspace = ROOT.resolve()
    if ARCHIVE_ROOT.is_symlink():
        return {**empty, "manifest_status": "archive_root_symlink_rejected"}
    archive_root = ARCHIVE_ROOT.resolve()
    if (archive_root == workspace or not archive_root.is_relative_to(workspace)
            or not archive_root.is_dir()):
        return {**empty, "manifest_status": "archive_root_unavailable_or_outside_workspace"}

    archive_path = ARCHIVE_ROOT / archive_id
    if archive_path.is_symlink():
        return {
            "archive_directory_exists": True,
            "manifest_exists": False,
            "manifest_status": "archive_directory_symlink_rejected",
        }
    resolved_archive = archive_path.resolve()
    if (resolved_archive == archive_root
            or not resolved_archive.is_relative_to(archive_root)):
        return {**empty, "manifest_status": "archive_path_outside_source_root"}
    if not resolved_archive.is_dir():
        return {
            "archive_directory_exists": False,
            "manifest_exists": False,
            "manifest_status": "archive_directory_missing",
        }

    manifest_path = resolved_archive / "manifest.json"
    if manifest_path.is_symlink():
        return {
            "archive_directory_exists": True,
            "manifest_exists": True,
            "manifest_status": "manifest_symlink_rejected",
        }
    if not manifest_path.is_file():
        return {
            "archive_directory_exists": True,
            "manifest_exists": False,
            "manifest_status": "manifest_missing",
        }
    try:
        if manifest_path.stat().st_size > operational_catalog.MAX_SOURCE_MANIFEST_BYTES:
            manifest_status = "manifest_oversize"
        else:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if not isinstance(manifest, dict) or manifest.get("archive_id") != archive_id:
                manifest_status = "manifest_invalid_or_identity_mismatch"
            elif not isinstance(manifest.get("status"), str):
                manifest_status = "manifest_status_invalid"
            else:
                manifest_status = manifest["status"][:40]
    except (OSError, UnicodeError, json.JSONDecodeError):
        manifest_status = "manifest_unreadable_or_invalid"
    return {
        "archive_directory_exists": True,
        "manifest_exists": True,
        "manifest_status": manifest_status,
    }


def _source_reservation_check() -> dict[str, Any]:
    """Read and summarize in-progress captures; never mutate reservations."""
    try:
        scan = operational_catalog.read_running_source_reservations(
            root=ROOT, db_path=CATALOG_DB_PATH,
        )
    except Exception as error:
        return {
            "status": "unavailable", "count": None, "truncated": False,
            "limit": operational_catalog.MAX_RESERVATION_REPORT_ROWS,
            "reservations": [], "error_type": type(error).__name__,
            "blockers": ["source_reservation_catalog_unavailable"],
        }

    if scan.get("status") == "catalog_missing":
        return {
            "status": "catalog_missing", "count": 0, "truncated": False,
            "limit": scan.get("limit"), "reservations": [], "blockers": [],
        }
    if scan.get("status") != "ready" or not isinstance(scan.get("rows"), list):
        return {
            "status": "unavailable", "count": None, "truncated": False,
            "limit": scan.get("limit"), "reservations": [],
            "blockers": ["source_reservation_catalog_unavailable"],
        }

    now = datetime.now(UTC)
    summaries = []
    for row in scan["rows"]:
        if not isinstance(row, dict):
            continue
        created_at = row.get("created_at_utc")
        try:
            age_seconds = round((now - parse_utc(created_at, "created_at_utc")).total_seconds(), 3)
        except (TypeError, ValueError):
            age_seconds = None
        summaries.append({
            "sequence": row.get("sequence"),
            "archive_id": row.get("archive_id"),
            "created_at_utc": created_at,
            "age_seconds": age_seconds,
            "target_end_utc": row.get("target_end_utc"),
            "retry_state": row.get("retry_state"),
            "review_state": row.get("review_state"),
            **_reservation_archive_state(row.get("archive_id")),
        })
    count = scan.get("count")
    has_reservations = isinstance(count, int) and count > 0 or bool(summaries)
    blockers = (
        ["unresolved_source_archive_reservations_require_manual_review"]
        if has_reservations else []
    )
    return {
        "status": "ready", "count": count,
        "truncated": scan.get("truncated") is True,
        "limit": scan.get("limit"), "reservations": summaries,
        "blockers": blockers,
    }


def create_plan(args: argparse.Namespace) -> dict[str, Any]:
    gold_run_id = safe_run_id(args.gold_run_id)
    issue_time = parse_utc(args.issue_time_utc, "issue_time_utc")
    run_time = parse_utc(args.run_time_utc, "run_time_utc")
    validate_times(issue_time, run_time, args.forecast_hours)
    points, points_path, points_sha256 = load_weather_points(gold_run_id)
    gold_pins = gold_reference_pins(gold_run_id, points_path, points_sha256)
    parameters = {
        "latitude": ",".join(f"{value:.6f}" for value in points.requested_lat),
        "longitude": ",".join(f"{value:.6f}" for value in points.requested_lon),
        "hourly": ",".join(WEATHER_VARIABLES),
        "models": WEATHER_MODEL,
        "run": run_time.strftime("%Y-%m-%dT%H:%M"),
        "forecast_hours": args.forecast_hours,
        "timezone": "GMT",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "wind_speed_unit": "ms",
        "cell_selection": "nearest",
    }
    env = dotenv_values(ROOT / ".env")
    weather_parameter_fingerprint = canonical_fingerprint(WEATHER_ENDPOINT, parameters)
    target_end = issue_time + timedelta(hours=TARGET_HOURS)
    capture_identity = _capture_identity(
        issue_time, run_time, args.forecast_hours, gold_run_id, points_sha256,
        gold_pins, weather_parameter_fingerprint,
    )
    capture_key = operational_catalog.source_capture_identity_sha256(capture_identity)
    reservation_check = _source_reservation_check()
    if reservation_check["blockers"]:
        capture_check = {
            "status": "skipped", "target_end_utc": target_end.isoformat(),
            "prior_count": None, "blockers": [],
        }
    else:
        capture_check = _capture_identity_check(target_end, capture_identity, capture_key)
    blockers = list(dict.fromkeys([
        *reservation_check["blockers"], *capture_check["blockers"],
    ]))
    return {
        "status": "blocked" if blockers else "dry_run",
        "blockers": blockers,
        "execution_allowed": not blockers,
        "source_reservation_check": reservation_check,
        "capture_identity_check": capture_check,
        "capture_identity": capture_identity,
        "capture_key_sha256": capture_key,
        "archive_root": str(ARCHIVE_ROOT),
        "gold_run_id": gold_run_id,
        "weather_reference_path": str(points_path),
        "weather_reference_sha256": points_sha256,
        **gold_pins,
        "location_count": len(points),
        "issue_time_utc": issue_time.isoformat(),
        "target_end_exclusive_utc": target_end.isoformat(),
        "weather_run_initialization_utc": run_time.isoformat(),
        "weather_model": WEATHER_MODEL,
        "weather_request_max_attempts": WEATHER_MAX_ATTEMPTS,
        "weather_endpoint": WEATHER_ENDPOINT,
        "weather_parameter_fingerprint": weather_parameter_fingerprint,
        "firms_availability_url_template": FIRMS_AVAILABILITY_TEMPLATE,
        "firms_key_present_in_dotenv": bool(env.get("FIRMS_MAP_KEY")),
        "forecast_availability_policy": "record local response receipt time; do not infer historical publication time",
        "writes_or_network_requests_performed": False,
    }


def execute(args: argparse.Namespace) -> dict[str, Any]:
    plan = create_plan(args)
    if plan.get("blockers"):
        return {
            "status": "blocked",
            "blockers": plan["blockers"],
            "source_reservation_check": plan.get("source_reservation_check"),
            "capture_identity_check": plan.get("capture_identity_check"),
            "capture_key_sha256": plan.get("capture_key_sha256"),
            "provider_requests_performed": False,
            "files_written": False,
            "training_ready": False,
            "writes_or_network_requests_performed": False,
        }
    issue_time = parse_utc(args.issue_time_utc, "issue_time_utc")
    run_time = parse_utc(args.run_time_utc, "run_time_utc")
    points, points_path, points_sha256 = load_weather_points(args.gold_run_id)
    gold_pins = gold_reference_pins(args.gold_run_id, points_path, points_sha256)
    if any(plan.get(key) != value for key, value in gold_pins.items()):
        raise RuntimeError("gold_reference_changed_during_collection_setup")
    archive_id = ("vintage_" + issue_time.strftime("%Y%m%dT%H%MZ") + "_" +
                  run_time.strftime("%Y%m%dT%H%MZ") + "_" + uuid.uuid4().hex[:8])
    created_at = datetime.now(UTC)
    target_end = issue_time + timedelta(hours=TARGET_HOURS)
    try:
        operational_catalog.reserve_source_archive(
            archive_id, target_end, root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=ARCHIVE_ROOT, created_at_utc=created_at,
            capture_identity=plan["capture_identity"],
        )
    except Exception as error:
        reason = str(error)
        conflict_prefixes = (
            "source_archive_capture_already_exists",
            "source_archive_capture_requires_explicit_refresh",
            "source_archive_legacy_identity_ambiguous",
            "source_archive_reservation_in_progress",
            "source_archive_catalog_backfill_required",
            "source_capture_identity_",
        )
        if any(reason.startswith(prefix) for prefix in conflict_prefixes):
            return {
                "status": "blocked",
                "archive_id": archive_id,
                "blockers": [f"atomic_source_reservation_recheck_failed:{reason[:160]}"],
                "provider_requests_performed": False,
                "files_written": False,
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        return {
            "status": "source_collection_failed",
            "archive_id": archive_id,
            "error": f"operational_catalog_reservation_failed:{type(error).__name__}",
            "provider_requests_performed": False,
            "files_written": False,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    archive_dir = ARCHIVE_ROOT / archive_id
    try:
        archive_dir.mkdir(parents=True, exist_ok=False)
        (archive_dir / "bronze").mkdir()
    except Exception as error:
        try:
            operational_catalog.update_retry_state(
                "source", archive_id, retry_state="held", review_state="required",
                review_reason="archive_directory_creation_failed",
                last_error=type(error).__name__, root=ROOT, db_path=CATALOG_DB_PATH,
            )
        except Exception:
            pass
        return {
            "status": "source_collection_failed",
            "archive_id": archive_id,
            "error": f"archive_directory_creation_failed:{type(error).__name__}",
            "provider_requests_performed": False,
            "files_written": True,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    manifest: dict[str, Any] = {
        "schema_version": 2,
        "archive_id": archive_id,
        "capture_key_sha256": plan["capture_key_sha256"],
        "status": "running",
        "created_at_utc": created_at.isoformat(),
        "gold_reference": {
            "gold_run_id": args.gold_run_id,
            "weather_points_path": str(points_path.relative_to(ROOT)),
            "weather_points_sha256": points_sha256,
            **gold_pins,
            "location_count": len(points),
        },
        "issue_time_utc": issue_time.isoformat(),
        "target_end_exclusive_utc": target_end.isoformat(),
        "weather": {
            "provider": "Open-Meteo",
            "endpoint": WEATHER_ENDPOINT,
            "model": WEATHER_MODEL,
            "run_initialization_time_utc": run_time.isoformat(),
            "forecast_hours_requested": args.forecast_hours,
            "parameter_fingerprint": plan["weather_parameter_fingerprint"],
            "max_request_attempts": WEATHER_MAX_ATTEMPTS,
            "variables": list(WEATHER_VARIABLES),
            "availability_policy": "first successful local response receipt; public publication time is not inferred",
        },
        "firms_availability": {
            "provider": "NASA FIRMS",
            "endpoint_template": FIRMS_AVAILABILITY_TEMPLATE,
            "scope": "dataset date-range snapshot; not proof of exact per-row settlement or first-publication time",
        },
        "artifacts": [],
    }
    try:
        write_json_atomic(archive_dir / "manifest.json", manifest)
    except Exception as error:
        try:
            operational_catalog.update_retry_state(
                "source", archive_id, retry_state="held", review_state="required",
                review_reason="initial_manifest_write_failed",
                last_error=type(error).__name__, root=ROOT, db_path=CATALOG_DB_PATH,
            )
        except Exception:
            pass
        return {
            "status": "source_collection_failed",
            "archive_id": archive_id,
            "error": f"initial_manifest_write_failed:{type(error).__name__}",
            "provider_requests_performed": False,
            "files_written": True,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    try:
        operational_catalog.register_source_archive(
            archive_id, root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=ARCHIVE_ROOT,
        )
    except Exception as error:
        return {
            "status": "source_collection_failed",
            "archive_id": archive_id,
            "error": f"operational_catalog_registration_failed:{type(error).__name__}",
            "provider_requests_performed": False,
            "files_written": True,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    try:
        params = {
            "latitude": ",".join(f"{value:.6f}" for value in points.requested_lat),
            "longitude": ",".join(f"{value:.6f}" for value in points.requested_lon),
            "hourly": ",".join(WEATHER_VARIABLES),
            "models": WEATHER_MODEL,
            "run": run_time.strftime("%Y-%m-%dT%H:%M"),
            "forecast_hours": args.forecast_hours,
            "timezone": "GMT",
            "temperature_unit": "celsius",
            "precipitation_unit": "mm",
            "wind_speed_unit": "ms",
            "cell_selection": "nearest",
        }
        request_fingerprint = canonical_fingerprint(WEATHER_ENDPOINT, params)
        if request_fingerprint != manifest["weather"]["parameter_fingerprint"]:
            raise RuntimeError("weather_request_identity_fingerprint_mismatch")
        weather_body, weather_headers, weather_received_at, weather_attempts = fetch_weather(params)
        weather_raw_path = archive_dir / "bronze" / "openmeteo_single_run.json"
        write_bytes_atomic(weather_raw_path, weather_body)
        manifest["weather"].update({
            "request_attempts": weather_attempts,
            "response_received_at_utc": weather_received_at.isoformat(),
            "response_http_headers": weather_headers,
            "request_parameters": {key: (value if key not in {"latitude", "longitude"}
                                            else f"{len(points)} locations")
                                   for key, value in params.items()},
            "request_fingerprint": request_fingerprint,
            "response_sha256": sha256_bytes(weather_body),
            "response_bytes": len(weather_body),
            "response_path": str(weather_raw_path.relative_to(archive_dir)),
        })
        payload = json.loads(weather_body)
        weather_frame, weather_summary = parse_hourly_payload(
            payload, points, issue_time, run_time, weather_received_at
        )
        manifest["weather"].update(weather_summary)
        if weather_received_at > issue_time:
            manifest["weather"]["weather_input_locally_complete_and_received_by_issue_time"] = False
            manifest["weather"]["asof_failure"] = "response_received_after_issue_time"
        weather_path = archive_dir / "silver" / "weather_hourly.parquet"
        save_parquet_atomic(weather_path, weather_frame)
        manifest["artifacts"].append({
            "path": str(weather_path.relative_to(archive_dir)),
            "sha256": sha256_file(weather_path),
            "bytes": weather_path.stat().st_size,
            "rows": len(weather_frame),
        })

        env = dotenv_values(ROOT / ".env")
        map_key = env.get("FIRMS_MAP_KEY")
        if not map_key:
            raise RuntimeError("firms_map_key_missing")
        firms_url = f"https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{map_key}/all"
        firms_body = bounded_download(firms_url, seconds=60, attempts=2)
        firms_received_at = datetime.now(UTC)
        availability = parse_availability(firms_body)
        availability_path = archive_dir / "bronze" / "firms_data_availability.csv"
        write_bytes_atomic(availability_path, firms_body)
        manifest["firms_availability"].update({
            "observed_at_utc": firms_received_at.isoformat(),
            "response_sha256": sha256_bytes(firms_body),
            "response_bytes": len(firms_body),
            "response_path": str(availability_path.relative_to(archive_dir)),
            "datasets": availability,
        })
        manifest["status"] = "complete"
        manifest["completed_at_utc"] = datetime.now(UTC).isoformat()
        manifest["weather_input_locally_complete_and_received_by_issue_time"] = bool(
            manifest["weather"].get("weather_input_locally_complete_and_received_by_issue_time")
            and manifest["weather"].get("core_values_complete")
        )
        manifest["training_ready"] = False
        manifest["not_training_ready_reason"] = (
            "single prospective vintage archive only; no feature join, matured labels, or operational model evaluation"
        )
        write_json_atomic(archive_dir / "manifest.json", manifest)
        try:
            operational_catalog.register_source_archive(
                archive_id, root=ROOT, db_path=CATALOG_DB_PATH,
                source_root=ARCHIVE_ROOT,
            )
        except Exception as error:
            return {
                "status": "source_catalog_registration_failed",
                "archive_id": archive_id,
                "archive_path": str(archive_dir),
                "error": f"operational_catalog_registration_failed:{type(error).__name__}",
                "provider_requests_performed": True,
                "files_written": True,
                "training_ready": False,
                "writes_or_network_requests_performed": True,
            }
        return {"status": "complete", "archive_id": archive_id,
                "archive_path": str(archive_dir),
                "weather_input_locally_complete_and_received_by_issue_time": (
                    manifest["weather_input_locally_complete_and_received_by_issue_time"]
                ),
                "training_ready": False,
                "weather_rows": len(weather_frame),
                "firms_datasets": len(availability),
                "manifest_sha256": sha256_file(archive_dir / "manifest.json")}
    except Exception as error:
        manifest["status"] = "failed"
        manifest["failed_at_utc"] = datetime.now(UTC).isoformat()
        manifest["error"] = f"{type(error).__name__}:{str(error)[:160]}"
        request_attempts = getattr(error, "attempts", None)
        if isinstance(request_attempts, int):
            manifest["weather"]["request_attempts"] = request_attempts
        write_json_atomic(archive_dir / "manifest.json", manifest)
        catalog_registration_error = None
        try:
            operational_catalog.register_source_archive(
                archive_id, root=ROOT, db_path=CATALOG_DB_PATH,
                source_root=ARCHIVE_ROOT,
            )
        except Exception as catalog_error:
            catalog_registration_error = type(catalog_error).__name__
        if catalog_registration_error:
            return {
                "status": "source_catalog_registration_failed",
                "archive_id": archive_id,
                "archive_path": str(archive_dir),
                "error": f"operational_catalog_registration_failed:{catalog_registration_error}",
                "provider_requests_performed": True,
                "files_written": True,
                "training_ready": False,
                "writes_or_network_requests_performed": True,
            }
        return {"status": "failed", "archive_id": archive_id,
                "archive_path": str(archive_dir), "error": manifest["error"]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", default=DEFAULT_GOLD_RUN_ID,
                        help="Existing Gold run that defines the archived 46 weather locations")
    parser.add_argument("--issue-time-utc", required=True,
                        help="Declared UTC decision time, e.g. 2026-11-01T00:00:00Z")
    parser.add_argument("--run-time-utc", required=True,
                        help="Forecast run initialization, e.g. 2026-10-31T00:00:00Z")
    parser.add_argument("--forecast-hours", type=int, default=72,
                        help="Hourly horizon requested from the single model run (24..240)")
    parser.add_argument("--execute", action="store_true",
                        help="Fetch and archive immutable source responses; default is no-write dry-run")
    args = parser.parse_args()
    try:
        result = execute(args) if args.execute else create_plan(args)
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
        return 0 if result.get("status") in {"complete", "dry_run"} else 1
    except Exception as error:
        print(json.dumps({"status": "failed", "error": f"{type(error).__name__}:{str(error)[:160]}"},
                         ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
