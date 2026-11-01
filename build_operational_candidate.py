"""Build an offline, unlabeled candidate table from one verified forecast archive.

This output is intentionally separate from retrospective Gold and is never
accepted by the current training pipeline. FIRMS availability metadata is not
used to create labels.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pandas as pd
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    PREDICTOR_COLUMNS,
    candidate_contract_fields,
)


ROOT = Path(__file__).resolve().parent
WILDFIRE_DATA_ROOT = ROOT / "data" / "wildfire_risk"
ARCHIVE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_sources"
CANDIDATE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_candidates"
FORECAST_MODEL = "ecmwf_ifs"
FORECAST_HOURS = 24
MAX_GRID_SNAP_DISTANCE_KM = 20.0
WEATHER_COLUMNS = (
    "temperature_2m_c", "relative_humidity_2m_pct",
    "precipitation_mm", "wind_speed_10m_ms",
)
def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", value):
        raise ValueError(f"{field}_invalid")
    return value


def _parse_utc(value: Any, field: str) -> pd.Timestamp:
    try:
        parsed = pd.Timestamp(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.tz_convert("UTC")


def _parse_utc_series(series: pd.Series, field: str) -> pd.Series:
    parsed_values = []
    for value in series:
        try:
            parsed = pd.Timestamp(value)
        except (TypeError, ValueError) as error:
            raise ValueError(f"{field}_invalid") from error
        if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
            raise ValueError(f"{field}_must_be_utc")
        parsed_values.append(parsed.tz_convert("UTC"))
    return pd.Series(pd.DatetimeIndex(parsed_values), index=series.index)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_json(path: Path, error_code: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(error_code) from error
    if not isinstance(value, dict):
        raise ValueError(error_code)
    return value


def _resolve_file(root: Path, relative_path: Any, field: str) -> Path:
    if not isinstance(relative_path, str) or not relative_path:
        raise ValueError(f"{field}_path_missing")
    root = root.resolve()
    candidate = (root / Path(relative_path)).resolve()
    if not candidate.is_relative_to(root) or candidate == root or not candidate.is_file():
        raise ValueError(f"{field}_path_invalid")
    return candidate


def _check_digest(path: Path, expected: Any, field: str) -> str:
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError(f"{field}_sha256_invalid")
    actual = _sha256(path)
    if actual != expected:
        raise ValueError(f"{field}_sha256_mismatch")
    return actual


def _verify_gold_output(root: Path, gold_manifest: dict[str, Any],
                        expected_path: Path, field: str) -> str:
    outputs = gold_manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("candidate_gold_output_inventory_missing")
    expected_path = expected_path.resolve()
    expected_name = expected_path.relative_to(root.resolve()).as_posix().casefold()
    matches = [item for item in outputs if isinstance(item, dict)
               and isinstance(item.get("name"), str)
               and Path(item["name"]).as_posix().casefold() == expected_name]
    if len(matches) != 1:
        raise ValueError(f"{field}_not_in_gold_output_inventory")
    entry = matches[0]
    recorded_path = _resolve_file(root, entry["name"], field)
    if recorded_path != expected_path:
        raise ValueError(f"{field}_path_mismatch")
    digest = _check_digest(recorded_path, entry.get("sha256"), field)
    if entry.get("bytes") != recorded_path.stat().st_size:
        raise ValueError(f"{field}_size_mismatch")
    return digest


def _verify_archive(archive_id: str) -> tuple[Path, dict[str, Any], dict[str, Any]]:
    archive_id = _safe_id(archive_id, "archive_id")
    archive_dir = (ARCHIVE_ROOT / archive_id).resolve()
    archive_root = ARCHIVE_ROOT.resolve()
    if not archive_dir.is_relative_to(archive_root) or not archive_dir.is_dir():
        raise FileNotFoundError("operational_archive_not_found")
    manifest_path = archive_dir / "manifest.json"
    manifest = _read_json(manifest_path, "operational_archive_manifest_invalid")
    if manifest.get("schema_version") != 2:
        raise ValueError("operational_archive_schema_unsupported")
    if manifest.get("archive_id") != archive_id or manifest.get("status") != "complete":
        raise ValueError("operational_archive_not_complete")
    if manifest.get("training_ready") is not False:
        raise ValueError("operational_archive_training_state_unexpected")

    weather = manifest.get("weather")
    firms = manifest.get("firms_availability")
    if not isinstance(weather, dict) or not isinstance(firms, dict):
        raise ValueError("operational_archive_source_sections_missing")
    if weather.get("model") != FORECAST_MODEL:
        raise ValueError("operational_archive_weather_model_mismatch")
    if weather.get("model_identity_verified_by_response") is not True:
        raise ValueError("operational_archive_weather_model_echo_unverified")
    provider_publication_time_verified = weather.get("provider_publication_time_verified")
    if not isinstance(provider_publication_time_verified, bool):
        raise ValueError("operational_archive_publication_time_verification_invalid")
    if weather.get("weather_input_locally_complete_and_received_by_issue_time") is not True:
        raise ValueError("operational_archive_weather_not_locally_ready_at_issue")
    if weather.get("core_values_complete") is not True:
        raise ValueError("operational_archive_weather_values_incomplete")

    artifact_inventory = manifest.get("artifacts")
    if not isinstance(artifact_inventory, list) or not artifact_inventory:
        raise ValueError("operational_archive_artifact_inventory_missing")
    verified_artifacts: dict[str, Path] = {}
    for item in artifact_inventory:
        if not isinstance(item, dict):
            raise ValueError("operational_archive_artifact_entry_invalid")
        artifact = _resolve_file(archive_dir, item.get("path"), "operational_archive_artifact")
        relative = artifact.relative_to(archive_dir).as_posix()
        if relative in verified_artifacts:
            raise ValueError("operational_archive_artifact_duplicate")
        _check_digest(artifact, item.get("sha256"), "operational_archive_artifact")
        if item.get("bytes") != artifact.stat().st_size:
            raise ValueError("operational_archive_artifact_size_mismatch")
        verified_artifacts[relative] = artifact

    weather_path = _resolve_file(archive_dir, weather.get("response_path"), "weather_response")
    weather_response_sha256 = _check_digest(
        weather_path, weather.get("response_sha256"), "weather_response"
    )
    firms_path = _resolve_file(archive_dir, firms.get("response_path"), "firms_availability_response")
    firms_response_sha256 = _check_digest(
        firms_path, firms.get("response_sha256"), "firms_availability_response"
    )
    normalized_weather = verified_artifacts.get("silver/weather_hourly.parquet")
    if normalized_weather is None:
        raise ValueError("operational_archive_normalized_weather_missing")

    gold_reference = manifest.get("gold_reference")
    if not isinstance(gold_reference, dict):
        raise ValueError("operational_archive_gold_reference_missing")
    gold_id = _safe_id(gold_reference.get("gold_run_id"), "gold_run_id")
    gold_dir = (WILDFIRE_DATA_ROOT / gold_id).resolve()
    if not gold_dir.is_relative_to(WILDFIRE_DATA_ROOT.resolve()) or not gold_dir.is_dir():
        raise FileNotFoundError("candidate_gold_reference_not_found")
    gold_manifest_path = gold_dir / "manifest.json"
    gold_manifest = _read_json(gold_manifest_path, "candidate_gold_manifest_invalid")
    if gold_manifest.get("status") != "complete" or gold_manifest.get("run_id") != gold_id:
        raise ValueError("candidate_gold_reference_not_complete")
    gold_manifest_sha256 = _check_digest(
        gold_manifest_path, gold_reference.get("gold_manifest_sha256"), "candidate_gold_manifest"
    )
    points_path = (gold_dir / "silver" / "era5_daily.parquet").resolve()
    reference_path = _resolve_file(ROOT, gold_reference.get("weather_points_path"), "gold_weather_reference")
    if reference_path != points_path:
        raise ValueError("candidate_gold_weather_reference_path_mismatch")
    points_sha256 = _check_digest(
        points_path, gold_reference.get("weather_points_sha256"), "gold_weather_reference"
    )
    grid_path = (gold_dir / "gold" / "grid_5000m.parquet").resolve()
    if not grid_path.is_file():
        raise FileNotFoundError("candidate_gold_grid_missing")
    archived_grid_path = _resolve_file(ROOT, gold_reference.get("grid_path"), "gold_grid")
    if archived_grid_path != grid_path:
        raise ValueError("candidate_gold_grid_path_mismatch")
    grid_sha256 = _check_digest(
        grid_path, gold_reference.get("grid_sha256"), "candidate_gold_grid"
    )
    _verify_gold_output(ROOT, gold_manifest, grid_path, "gold_grid")
    _verify_gold_output(ROOT, gold_manifest, points_path, "gold_weather_reference")
    if gold_reference.get("location_count") != weather.get("locations"):
        raise ValueError("candidate_gold_weather_location_count_mismatch")

    return archive_dir, manifest, {
        "archive_manifest_sha256": _sha256(manifest_path),
        "weather_response_sha256": weather_response_sha256,
        "firms_availability_response_sha256": firms_response_sha256,
        "weather_parquet_path": normalized_weather,
        "gold_dir": gold_dir,
        "gold_manifest_sha256": gold_manifest_sha256,
        "gold_grid_path": grid_path,
        "gold_grid_sha256": grid_sha256,
        "weather_points_path": points_path,
        "weather_points_sha256": points_sha256,
        "gold_manifest": gold_manifest,
        "gold_reference": gold_reference,
        "weather": weather,
        "firms_availability": firms,
    }


def build_candidate(archive_id: str) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Verify a complete source archive and return an unlabeled cell candidate."""
    archive_id = _safe_id(archive_id, "archive_id")
    archive_dir, archive_manifest, evidence = _verify_archive(archive_id)
    weather_meta = evidence["weather"]
    provider_publication_time_verified = weather_meta.get(
        "provider_publication_time_verified"
    )
    gold_manifest = evidence["gold_manifest"]
    issue_time = _parse_utc(archive_manifest.get("issue_time_utc"), "issue_time_utc")
    target_end = _parse_utc(archive_manifest.get("target_end_exclusive_utc"), "target_end_exclusive_utc")
    expected_end = issue_time + pd.Timedelta(FORECAST_HOURS, unit="h")
    if target_end != expected_end:
        raise ValueError("candidate_target_window_mismatch")
    weather_run_time = _parse_utc(
        weather_meta.get("run_initialization_time_utc"), "weather_run_initialization_time_utc"
    )
    try:
        forecast_hours_requested = int(weather_meta.get("forecast_hours_requested"))
    except (TypeError, ValueError) as error:
        raise ValueError("candidate_forecast_horizon_invalid") from error
    if (not 24 <= forecast_hours_requested <= 240 or issue_time <= weather_run_time
            or issue_time.minute or issue_time.second or issue_time.microsecond
            or weather_run_time.minute or weather_run_time.second or weather_run_time.microsecond
            or weather_run_time.hour not in {0, 6, 12, 18}
            or issue_time + pd.Timedelta(forecast_hours_requested, unit="h") < target_end):
        raise ValueError("candidate_weather_run_time_invalid")
    received_at = _parse_utc(weather_meta.get("response_received_at_utc"), "weather_response_received_at_utc")
    if received_at > issue_time:
        raise ValueError("candidate_weather_received_after_issue")

    points = pd.read_parquet(evidence["weather_points_path"], columns=[
        "weather_grid_id", "requested_lat", "requested_lon",
    ])
    if (points.empty or points.isna().any().any()
            or points.weather_grid_id.duplicated().any()):
        raise ValueError("candidate_gold_weather_points_invalid")
    points["weather_grid_id"] = points.weather_grid_id.astype(str)
    points["requested_lat"] = pd.to_numeric(points.requested_lat, errors="coerce")
    points["requested_lon"] = pd.to_numeric(points.requested_lon, errors="coerce")
    if (not points.requested_lat.map(math.isfinite).all()
            or not points.requested_lon.map(math.isfinite).all()):
        raise ValueError("candidate_gold_weather_point_coordinates_invalid")

    weather = pd.read_parquet(evidence["weather_parquet_path"])
    required_weather_columns = {
        "weather_grid_id", "requested_lat", "requested_lon", "source_grid_distance_km",
        "weather_run_time_utc", "issue_time_utc", "valid_time_utc", "available_at_utc",
        *WEATHER_COLUMNS,
    }
    if not required_weather_columns.issubset(weather.columns):
        raise ValueError("candidate_normalized_weather_schema_invalid")
    if weather.empty or weather[list(required_weather_columns)].isna().any().any():
        raise ValueError("candidate_normalized_weather_has_missing_values")
    weather["issue_time_utc"] = _parse_utc_series(weather.issue_time_utc, "candidate_weather_issue_time")
    weather["valid_time_utc"] = _parse_utc_series(weather.valid_time_utc, "candidate_weather_valid_time")
    weather["available_at_utc"] = _parse_utc_series(weather.available_at_utc, "candidate_weather_available_at")
    weather["weather_run_time_utc"] = _parse_utc_series(weather.weather_run_time_utc, "candidate_weather_run_time")
    weather["weather_grid_id"] = weather.weather_grid_id.astype(str)
    for column in ("requested_lat", "requested_lon"):
        weather[column] = pd.to_numeric(weather[column], errors="coerce")
        if weather[column].isna().any() or not weather[column].map(math.isfinite).all():
            raise ValueError("candidate_weather_requested_coordinates_invalid")
    if not weather.issue_time_utc.eq(issue_time).all():
        raise ValueError("candidate_weather_issue_time_mismatch")
    if not weather.weather_run_time_utc.eq(weather_run_time).all():
        raise ValueError("candidate_weather_run_time_mismatch")
    if not weather.available_at_utc.eq(received_at).all() or weather.available_at_utc.gt(issue_time).any():
        raise ValueError("candidate_weather_availability_mismatch")
    if weather.duplicated(["weather_grid_id", "valid_time_utc"]).any():
        raise ValueError("candidate_weather_duplicate_location_hour")
    point_ids = set(points.weather_grid_id.astype(str))
    weather_ids = set(weather.weather_grid_id.astype(str))
    if point_ids != weather_ids:
        raise ValueError("candidate_weather_location_set_mismatch")
    reference_coordinates = points.rename(columns={
        "requested_lat": "reference_requested_lat",
        "requested_lon": "reference_requested_lon",
    })[["weather_grid_id", "reference_requested_lat", "reference_requested_lon"]]
    weather = weather.merge(reference_coordinates, on="weather_grid_id", how="left",
                            validate="many_to_one")
    if (weather.reference_requested_lat.isna().any() or weather.reference_requested_lon.isna().any()
            or not (weather.requested_lat.sub(weather.reference_requested_lat).abs() <= 1e-6).all()
            or not (weather.requested_lon.sub(weather.reference_requested_lon).abs() <= 1e-6).all()):
        raise ValueError("candidate_weather_requested_coordinates_mismatch")
    expected_times = pd.date_range(issue_time, periods=FORECAST_HOURS, freq="h", tz="UTC")
    expected_time_values = set(expected_times)
    for weather_grid_id, group in weather.groupby("weather_grid_id", sort=False):
        if (len(group) != FORECAST_HOURS
                or set(group.valid_time_utc) != expected_time_values
                or not group.valid_time_utc.is_monotonic_increasing):
            raise ValueError("candidate_weather_hours_not_exact_24h")
    snap_distance = pd.to_numeric(weather.source_grid_distance_km, errors="coerce")
    if (snap_distance.isna().any() or not snap_distance.map(math.isfinite).all()
            or snap_distance.lt(0).any() or snap_distance.gt(MAX_GRID_SNAP_DISTANCE_KM).any()):
        raise ValueError("candidate_weather_grid_snap_distance_invalid")
    weather["source_grid_distance_km"] = snap_distance
    for column in WEATHER_COLUMNS:
        values = pd.to_numeric(weather[column], errors="coerce")
        if values.isna().any() or not values.map(math.isfinite).all():
            raise ValueError("candidate_weather_numeric_values_invalid")
        weather[column] = values

    grid_path = evidence["gold_grid_path"]
    if not grid_path.is_file() or evidence["gold_grid_sha256"] is None:
        raise FileNotFoundError("candidate_gold_grid_missing")
    grid_columns = [
        "grid_id", "grid_version", "weather_grid_id", "forest_fraction",
        "elevation_center_m", "slope_estimate_deg", "center_lon", "center_lat",
        "weather_distance_km",
    ]
    try:
        grid = pd.read_parquet(grid_path, columns=grid_columns)
    except (OSError, ValueError, KeyError) as error:
        raise ValueError("candidate_gold_grid_schema_invalid") from error
    grid_meta = gold_manifest.get("grid")
    grid_meta = grid_meta if isinstance(grid_meta, dict) else {}
    try:
        forest_threshold = float(grid_meta["forest_threshold"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("candidate_gold_forest_threshold_missing") from error
    if not math.isfinite(forest_threshold) or not 0 <= forest_threshold <= 1:
        raise ValueError("candidate_gold_forest_threshold_invalid")
    if grid.grid_id.isna().any() or grid.grid_id.duplicated().any():
        raise ValueError("candidate_gold_grid_ids_invalid")
    eligible = grid.loc[pd.to_numeric(grid.forest_fraction, errors="coerce") >= forest_threshold].copy()
    expected_eligible_count = grid_meta.get("forest_eligible_cells")
    if expected_eligible_count is not None and len(eligible) != expected_eligible_count:
        raise ValueError("candidate_gold_forest_eligible_count_mismatch")
    if eligible.empty or eligible.weather_grid_id.isna().any():
        raise ValueError("candidate_gold_eligible_grid_weather_mapping_missing")
    if not set(eligible.weather_grid_id.astype(str)).issubset(weather_ids):
        raise ValueError("candidate_gold_grid_weather_join_incomplete")
    static_numeric = ["forest_fraction", "elevation_center_m", "slope_estimate_deg",
                      "center_lon", "center_lat", "weather_distance_km"]
    for column in static_numeric:
        eligible[column] = pd.to_numeric(eligible[column], errors="coerce")
        if eligible[column].isna().any() or not eligible[column].map(math.isfinite).all():
            raise ValueError(f"candidate_gold_static_feature_invalid_{column}")

    aggregation = {
        "forecast_temperature_mean_24h_c": ("temperature_2m_c", "mean"),
        "forecast_temperature_max_24h_c": ("temperature_2m_c", "max"),
        "forecast_temperature_min_24h_c": ("temperature_2m_c", "min"),
        "forecast_relative_humidity_mean_24h_pct": ("relative_humidity_2m_pct", "mean"),
        "forecast_relative_humidity_min_24h_pct": ("relative_humidity_2m_pct", "min"),
        "forecast_precipitation_sum_24h_mm": ("precipitation_mm", "sum"),
        "forecast_wind_speed_mean_24h_ms": ("wind_speed_10m_ms", "mean"),
        "forecast_wind_speed_max_24h_ms": ("wind_speed_10m_ms", "max"),
    }
    named_aggregations = {name: (source, operation) for name, (source, operation) in aggregation.items()}
    aggregated = weather.groupby("weather_grid_id", sort=True).agg(**named_aggregations).reset_index()
    result = eligible.merge(aggregated, on="weather_grid_id", how="left", validate="many_to_one")
    if len(result) != len(eligible) or result[list(aggregation)].isna().any().any():
        raise ValueError("candidate_weather_grid_join_incomplete")
    for column in PREDICTOR_COLUMNS:
        result[column] = pd.to_numeric(result[column], errors="coerce").astype("float32")
        if result[column].isna().any() or not result[column].map(math.isfinite).all():
            raise ValueError(f"candidate_feature_contract_value_invalid_{column}")

    result["issue_time_utc"] = issue_time
    result["target_start_utc"] = issue_time
    result["target_end_exclusive_utc"] = target_end
    result["target_horizon_hours"] = FORECAST_HOURS
    result["source_vintage_id"] = archive_id
    result["source_manifest_id"] = archive_id
    result["weather_model"] = FORECAST_MODEL
    result["weather_run_time_utc"] = weather_run_time
    result["weather_available_at_utc"] = received_at
    result["weather_availability_method"] = "local_response_receipt_time"
    result["weather_provider_publication_time_verified"] = provider_publication_time_verified
    result["weather_asof_status"] = (
        "collector_recorded_available_by_issue_provider_publication_verified"
        if provider_publication_time_verified
        else "collector_recorded_available_by_issue_provider_publication_unverified"
    )
    result["archive_manifest_sha256"] = evidence["archive_manifest_sha256"]
    result["weather_response_sha256"] = evidence["weather_response_sha256"]
    result["weather_hourly_sha256"] = _sha256(evidence["weather_parquet_path"])
    result["firms_availability_response_sha256"] = evidence["firms_availability_response_sha256"]
    result["gold_run_id"] = evidence["gold_reference"]["gold_run_id"]
    result["gold_manifest_sha256"] = evidence["gold_manifest_sha256"]
    result["gold_grid_sha256"] = evidence["gold_grid_sha256"]
    result["label_detection_any"] = pd.Series(pd.array([pd.NA] * len(result), dtype="Int8"), index=result.index)
    result["label_status"] = "pending_observation"
    result["label_available_at_utc"] = pd.Series(pd.NaT, index=result.index, dtype="datetime64[ns, UTC]")
    result["label_vintage_id"] = pd.Series(pd.NA, index=result.index, dtype="string")
    result["training_ready"] = False
    result["candidate_status"] = "prospective_unlabeled_candidate"
    result = result.sort_values("grid_id", kind="stable").reset_index(drop=True)
    if result.grid_id.duplicated().any() or result.label_detection_any.notna().any():
        raise ValueError("candidate_output_invariant_failed")

    candidate_manifest = {
        "schema_version": 1,
        **candidate_contract_fields(),
        "candidate_id": archive_id,
        "status": "candidate_only",
        "training_ready": False,
        "not_training_ready_reason": (
            "FIRMS availability is coverage metadata only; no outcome detections, matured labels, "
            "or operational model evaluation are joined."
        ),
        "row_count": len(result),
        "grain": "one forest-eligible grid cell for one issue time and one forecast vintage",
        "issue_time_utc": issue_time.isoformat(),
        "target_window": {"start_inclusive_utc": issue_time.isoformat(),
                          "end_exclusive_utc": target_end.isoformat(),
                          "horizon_hours": FORECAST_HOURS},
        "source_vintage_id": archive_id,
        "source_archive": {
            "archive_id": archive_id,
            "archive_manifest_sha256": evidence["archive_manifest_sha256"],
            "weather_response_sha256": evidence["weather_response_sha256"],
            "weather_hourly_sha256": _sha256(evidence["weather_parquet_path"]),
            "firms_availability_response_sha256": evidence["firms_availability_response_sha256"],
            "firms_availability_role": "coverage_metadata_only_not_a_label_source",
        },
        "gold_reference": {
            "gold_run_id": evidence["gold_reference"]["gold_run_id"],
            "gold_manifest_sha256": evidence["gold_manifest_sha256"],
            "gold_grid_sha256": evidence["gold_grid_sha256"],
            "forest_threshold": forest_threshold,
            "eligible_cells": len(result),
        },
        "weather": {
            "provider": "Open-Meteo",
            "model": FORECAST_MODEL,
            "run_initialization_time_utc": weather_run_time.isoformat(),
            "response_received_at_utc": received_at.isoformat(),
            "response_received_by_issue_time": True,
            "provider_publication_time_verified": provider_publication_time_verified,
            "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
            "input_locations": int(weather.weather_grid_id.nunique()),
            "input_rows": len(weather),
        },
        "label": {
            "label_detection_any": None,
            "label_status": "pending_observation",
            "label_available_at_utc": None,
            "label_vintage_id": None,
            "reason": "No archived FIRMS hotspot outcome response is joined to this candidate.",
        },
        "static_source_availability_verified": False,
        "artifacts": [],
    }
    return result, candidate_manifest


def _write_candidate(archive_id: str, frame: pd.DataFrame,
                     manifest: dict[str, Any]) -> Path:
    archive_id = _safe_id(archive_id, "archive_id")
    root = CANDIDATE_ROOT.resolve()
    root.mkdir(parents=True, exist_ok=True)
    final_dir = (root / archive_id).resolve()
    if not final_dir.is_relative_to(root) or final_dir.exists():
        raise FileExistsError("candidate_output_already_exists_or_invalid")
    stage_dir = root / f".{archive_id}.{uuid.uuid4().hex}.tmp"
    stage_dir.mkdir(exist_ok=False)
    try:
        candidate_path = stage_dir / "candidate.parquet"
        frame.to_parquet(candidate_path, index=False)
        written_manifest = dict(manifest)
        written_manifest["artifacts"] = [{
            "path": "candidate.parquet",
            "sha256": _sha256(candidate_path),
            "bytes": candidate_path.stat().st_size,
            "rows": len(frame),
        }]
        manifest_path = stage_dir / "manifest.json"
        temporary_manifest = stage_dir / "manifest.json.part"
        temporary_manifest.write_text(
            json.dumps(written_manifest, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(temporary_manifest, manifest_path)
        stage_dir.replace(final_dir)
    except Exception:
        resolved_stage = stage_dir.resolve()
        if resolved_stage.is_relative_to(root) and resolved_stage != root and resolved_stage.exists():
            shutil.rmtree(resolved_stage)
        raise
    return final_dir


def write_candidate(archive_id: str) -> Path:
    """Verify the source archive and write its candidate without accepting caller-supplied rows."""
    frame, manifest = build_candidate(archive_id)
    return _write_candidate(archive_id, frame, manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-id", required=True,
                        help="completed archive under data/wildfire_refresh/operational_sources")
    parser.add_argument("--write", action="store_true",
                        help="write a separate unlabeled candidate; default only validates and previews")
    args = parser.parse_args()
    try:
        if args.write:
            output_dir = write_candidate(args.archive_id)
            manifest = _read_json(output_dir / "manifest.json", "candidate_output_manifest_invalid")
            result = {"status": "candidate_only", "output_dir": str(output_dir),
                      "row_count": manifest["row_count"], "training_ready": False,
                      "issue_time_utc": manifest["issue_time_utc"]}
        else:
            frame, manifest = build_candidate(args.archive_id)
            result = {"status": "dry_run", "candidate_status": "candidate_only",
                      "would_write": str(CANDIDATE_ROOT / args.archive_id),
                      "row_count": len(frame), "training_ready": False,
                      "issue_time_utc": manifest["issue_time_utc"],
                      "label_status": "pending_observation"}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except Exception as error:
        print(json.dumps({"status": "failed", "error": f"{type(error).__name__}:{str(error)[:160]}"},
                         ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
