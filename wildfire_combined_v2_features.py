"""In-memory feature transformation for verified combined-v2 source tables.

This module never reads providers and never writes files. Source loaders must
verify manifests, artifact hashes, clock/publication evidence, and Gold pins
before calling :func:`build_features_from_verified_sources`.
"""
from __future__ import annotations

import hashlib
import json
import math
from datetime import timedelta
from typing import Any

import numpy as np
import pandas as pd

import wildfire_prospective_contracts as contracts


OBSERVED_WEATHER_COLUMNS = (
    "temperature_2m_c", "relative_humidity_2m_pct",
    "precipitation_mm", "wind_speed_10m_ms",
)
FORECAST_WEATHER_COLUMNS = OBSERVED_WEATHER_COLUMNS
ALLOWED_AVAILABILITY_METHODS = {
    "verified_provider_publication",
    "contemporaneous_capture_with_attested_utc_clock",
}
WEATHER_COVERAGE_MINIMUM = 0.90
FORECAST_HOURS = 24
NEIGHBOR_RADIUS_KM = 10.0
EARTH_MEAN_RADIUS_KM = 6371.0088
GOLD_GRID_CRS = "EPSG:6933"
OUTPUT_METADATA_COLUMNS = (
    "source_vintage_id", "historical_weather_vintage_id", "fire_history_vintage_id",
    "gold_run_id", "target_start_utc", "target_end_exclusive_utc",
    "weather_coverage_24h", "weather_coverage_7d", "fire_source_status",
    "availability_provenance", "availability_method", "source_asof_status",
    "weather_variable_coverage_24h", "weather_variable_coverage_7d",
    "is_synthetic", "candidate_status", "missing_features", "data_status",
    "reason_code",
)
OUTPUT_COLUMNS = (
    "grid_id", "issue_time_utc", "feature_snapshot_id",
    *contracts.COMBINED_PREDICTOR_COLUMNS,
    *OUTPUT_METADATA_COLUMNS,
)

OBSERVED_AGGREGATIONS = {
    "observed_temperature_mean_prev24h_c": ("temperature_2m_c", "mean", "prev24h"),
    "observed_temperature_max_prev24h_c": ("temperature_2m_c", "max", "prev24h"),
    "observed_humidity_mean_prev24h_pct": ("relative_humidity_2m_pct", "mean", "prev24h"),
    "observed_humidity_min_prev24h_pct": ("relative_humidity_2m_pct", "min", "prev24h"),
    "observed_precipitation_sum_prev24h_mm": ("precipitation_mm", "sum", "prev24h"),
    "observed_wind_speed_mean_prev24h_ms": ("wind_speed_10m_ms", "mean", "prev24h"),
    "observed_wind_speed_max_prev24h_ms": ("wind_speed_10m_ms", "max", "prev24h"),
    "observed_precipitation_sum_prev7d_mm": ("precipitation_mm", "sum", "prev7d"),
    "observed_temperature_mean_prev7d_c": ("temperature_2m_c", "mean", "prev7d"),
    "observed_humidity_mean_prev7d_pct": ("relative_humidity_2m_pct", "mean", "prev7d"),
}
OBSERVED_7D_IMPUTABLE_FEATURES = {
    "observed_precipitation_sum_prev7d_mm": "precipitation_mm",
    "observed_temperature_mean_prev7d_c": "temperature_2m_c",
    "observed_humidity_mean_prev7d_pct": "relative_humidity_2m_pct",
}
OBSERVED_WEATHER_SOURCE_COLUMNS = (
    "temperature_2m_c", "relative_humidity_2m_pct",
    "precipitation_mm", "wind_speed_10m_ms",
)
OBSERVED_7D_WEATHER_SOURCE_COLUMNS = (
    "temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm",
)
FORECAST_AGGREGATIONS = {
    "forecast_temperature_mean_next24h_c": ("temperature_2m_c", "mean"),
    "forecast_temperature_max_next24h_c": ("temperature_2m_c", "max"),
    "forecast_temperature_min_next24h_c": ("temperature_2m_c", "min"),
    "forecast_relative_humidity_mean_next24h_pct": ("relative_humidity_2m_pct", "mean"),
    "forecast_relative_humidity_min_next24h_pct": ("relative_humidity_2m_pct", "min"),
    "forecast_precipitation_sum_next24h_mm": ("precipitation_mm", "sum"),
    "forecast_wind_speed_mean_next24h_ms": ("wind_speed_10m_ms", "mean"),
    "forecast_wind_speed_max_next24h_ms": ("wind_speed_10m_ms", "max"),
}
SOURCE_PIN_FIELDS = {
    "forecast": ("source_vintage_id", "source_manifest_sha256", "forecast_artifact_sha256"),
    "historical_weather": (
        "historical_weather_vintage_id", "historical_weather_manifest_sha256",
        "historical_weather_artifact_sha256",
    ),
    "fire_history": (
        "fire_history_vintage_id", "fire_history_manifest_sha256",
        "fire_history_artifact_sha256",
    ),
    "gold": ("gold_run_id", "gold_manifest_sha256", "gold_grid_sha256"),
}


class CombinedV2FeatureError(ValueError):
    """Stable machine-readable failure from the combined-v2 feature builder."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _utc_timestamp(value: Any, code: str) -> pd.Timestamp:
    try:
        timestamp = pd.Timestamp(value)
    except (OverflowError, TypeError, ValueError) as error:
        raise CombinedV2FeatureError(code) from error
    if (pd.isna(timestamp) or timestamp.tzinfo is None
            or timestamp.utcoffset() != timedelta(0)):
        raise CombinedV2FeatureError(code)
    return timestamp.tz_convert("UTC")


def _utc_series(frame: pd.DataFrame, column: str, code: str) -> pd.Series:
    if column not in frame.columns:
        raise CombinedV2FeatureError(f"{code}_column_missing")
    values = [_utc_timestamp(value, code) for value in frame[column].tolist()]
    return pd.Series(pd.DatetimeIndex(values), index=frame.index, dtype="datetime64[ns, UTC]")


def _require_columns(frame: Any, columns: set[str], code: str) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or not columns.issubset(frame.columns):
        raise CombinedV2FeatureError(code)
    return frame.copy()


def _finite_series(frame: pd.DataFrame, column: str) -> pd.Series:
    values = pd.to_numeric(frame[column], errors="coerce")
    return values.where(np.isfinite(values), np.nan).astype("float64")


def _record_availability(
    frame: pd.DataFrame,
    *,
    issue_time: pd.Timestamp,
    source_name: str,
    evidence: dict[str, Any],
    enforce_issue_time: bool = True,
) -> None:
    if "availability_method" not in frame.columns:
        raise CombinedV2FeatureError(f"{source_name}_availability_method_missing")
    method = evidence.get("availability_method")
    if method not in ALLOWED_AVAILABILITY_METHODS:
        raise CombinedV2FeatureError(f"{source_name}_availability_method_unverified")
    for column in ("retrieved_at_utc", "available_at_utc"):
        frame[column] = _utc_series(frame, column, f"{source_name}_{column}_invalid")
    source_column = "source_available_at_utc"
    if method == "verified_provider_publication":
        frame[source_column] = _utc_series(
            frame, source_column, f"{source_name}_{source_column}_invalid",
        )
    else:
        if source_column not in frame.columns:
            raise CombinedV2FeatureError(
                f"{source_name}_{source_column}_column_missing",
            )
        if frame[source_column].notna().any():
            raise CombinedV2FeatureError(
                f"{source_name}_{source_column}_must_be_null_for_capture",
            )
        frame[source_column] = pd.Series(
            pd.to_datetime(frame[source_column], utc=True),
            index=frame.index,
            dtype="datetime64[ns, UTC]",
        )
    if frame["availability_method"].isna().any() or not frame[
        "availability_method"
    ].eq(method).all():
        raise CombinedV2FeatureError(f"{source_name}_availability_method_mismatch")
    if method == "verified_provider_publication":
        if evidence.get("publication_time_verified") is not True:
            raise CombinedV2FeatureError(f"{source_name}_publication_time_unverified")
        if not frame["source_available_at_utc"].eq(
            frame["available_at_utc"]
        ).all():
            raise CombinedV2FeatureError(f"{source_name}_publication_time_mismatch")
    else:
        if evidence.get("clock_attestation_verified") is not True:
            raise CombinedV2FeatureError(f"{source_name}_utc_clock_unattested")
        if not frame["retrieved_at_utc"].eq(frame["available_at_utc"]).all():
            raise CombinedV2FeatureError(f"{source_name}_capture_time_mismatch")
    if enforce_issue_time and frame["available_at_utc"].gt(issue_time).any():
        raise CombinedV2FeatureError(f"{source_name}_available_after_issue")


def _validate_component_evidence(
    source_pins: dict[str, str],
    source_evidence: dict[str, dict[str, Any]],
    issue_time: pd.Timestamp,
) -> bool:
    if set(source_pins) != set(contracts.COMBINED_SNAPSHOT_COMPONENT_FIELDS):
        raise CombinedV2FeatureError("combined_v2_source_pins_incomplete")
    for field, value in source_pins.items():
        if not isinstance(value, str) or not value.strip():
            raise CombinedV2FeatureError(f"combined_v2_source_pin_invalid_{field}")
        if field in contracts.COMBINED_SNAPSHOT_HASH_FIELDS and (
            len(value) != 64
            or any(char not in "0123456789abcdef" for char in value)
        ):
            raise CombinedV2FeatureError(f"combined_v2_source_hash_invalid_{field}")
    if set(source_evidence) != set(SOURCE_PIN_FIELDS):
        raise CombinedV2FeatureError("combined_v2_source_evidence_incomplete")
    for source_name, pin_fields in SOURCE_PIN_FIELDS.items():
        evidence = source_evidence.get(source_name)
        if not isinstance(evidence, dict) or evidence.get("status") != "verified":
            raise CombinedV2FeatureError(f"{source_name}_source_not_verified")
        if evidence.get("presence") != "present":
            raise CombinedV2FeatureError(f"{source_name}_bundle_not_present")
        if evidence.get("integrity") != "verified":
            raise CombinedV2FeatureError(f"{source_name}_integrity_not_verified")
        if evidence.get("asof") != "eligible":
            raise CombinedV2FeatureError(f"{source_name}_asof_unproven")
        if evidence.get("coverage") not in {"complete", "incomplete"}:
            raise CombinedV2FeatureError(f"{source_name}_coverage_status_invalid")
        if any(evidence.get(key) != source_pins[field]
               for key, field in zip(("source_id", "manifest_sha256", "artifact_sha256"), pin_fields)):
            raise CombinedV2FeatureError(f"{source_name}_source_pin_mismatch")
        try:
            available_at = _utc_timestamp(
                evidence.get("available_at_utc"),
                f"{source_name}_available_at_invalid",
            )
        except CombinedV2FeatureError:
            raise
        # Weather and detection records are gated individually below. A
        # component-level manifest time can include noncontributing rows, so
        # it is provenance only for those sources. Gold has no per-row
        # availability fields; its static release bound is checked separately.
        if source_name == "gold" and available_at > issue_time:
            raise CombinedV2FeatureError(f"{source_name}_source_available_after_issue")
        method = evidence.get("availability_method")
        if method not in ALLOWED_AVAILABILITY_METHODS:
            raise CombinedV2FeatureError(f"{source_name}_availability_method_unverified")
        if (method == "verified_provider_publication"
                and evidence.get("publication_time_verified") is not True):
            raise CombinedV2FeatureError(f"{source_name}_publication_time_unverified")
        if (method == "contemporaneous_capture_with_attested_utc_clock"
                and evidence.get("clock_attestation_verified") is not True):
            raise CombinedV2FeatureError(f"{source_name}_utc_clock_unattested")
        attestation_hash = evidence.get("attestation_sha256")
        if (not isinstance(attestation_hash, str) or len(attestation_hash) != 64
                or any(char not in "0123456789abcdef" for char in attestation_hash)):
            raise CombinedV2FeatureError(f"{source_name}_availability_attestation_unpinned")
    if source_evidence["gold"]["coverage"] != "complete":
        raise CombinedV2FeatureError("gold_grid_coverage_incomplete")
    history = source_evidence["historical_weather"]
    coverage_start = _utc_timestamp(
        history.get("coverage_start_utc"), "historical_weather_coverage_start_invalid",
    )
    coverage_end = _utc_timestamp(
        history.get("coverage_end_exclusive_utc"),
        "historical_weather_coverage_end_invalid",
    )
    if coverage_start > coverage_end:
        raise CombinedV2FeatureError("historical_weather_coverage_interval_invalid")
    if (history["coverage"] == "complete"
            and (coverage_start > issue_time - pd.Timedelta(days=7)
                 or coverage_end < issue_time)):
        raise CombinedV2FeatureError("historical_weather_coverage_claim_invalid")
    fire = source_evidence["fire_history"]
    fire_start = _utc_timestamp(
        fire.get("coverage_start_utc"), "fire_history_coverage_start_invalid",
    )
    fire_end = _utc_timestamp(
        fire.get("coverage_end_exclusive_utc"), "fire_history_coverage_end_invalid",
    )
    fire_complete = fire.get("snapshot_complete_for_region_and_window")
    if (not isinstance(fire_complete, bool)
            or fire_start > fire_end
            or fire_complete != (fire["coverage"] == "complete")
            or (fire_complete and (
                fire_start > issue_time - pd.Timedelta(days=7)
                or fire_end < issue_time
            ))):
        raise CombinedV2FeatureError("fire_history_snapshot_coverage_invalid")
    forecast_issue = _utc_timestamp(
        source_evidence["forecast"].get("issue_time_utc"),
        "forecast_issue_time_invalid",
    )
    if forecast_issue != issue_time:
        raise CombinedV2FeatureError("forecast_issue_time_mismatch")
    return fire_complete


def _availability_provenance(
    frame: pd.DataFrame | None,
    *,
    evidence: dict[str, Any],
    component_record_count: int = 0,
) -> dict[str, Any]:
    component_available_at = _utc_timestamp(
        evidence["available_at_utc"], "component_available_at_invalid",
    )
    result: dict[str, Any] = {
        "availability_method": evidence["availability_method"],
        "coverage_status": evidence["coverage"],
        "component_available_at_utc": component_available_at.isoformat().replace(
            "+00:00", "Z",
        ),
        "attestation_sha256": evidence["attestation_sha256"],
        "contributing_record_count": component_record_count,
        "max_source_available_at_utc": None,
        "max_retrieved_at_utc": None,
        "max_available_at_utc": None,
    }
    if frame is None or frame.empty:
        if component_record_count:
            method = evidence["availability_method"]
            if method == "verified_provider_publication":
                result["max_source_available_at_utc"] = (
                    result["component_available_at_utc"]
                )
            else:
                result["max_retrieved_at_utc"] = result[
                    "component_available_at_utc"
                ]
            result["max_available_at_utc"] = result[
                "component_available_at_utc"
            ]
        return result
    result["contributing_record_count"] = int(len(frame))
    for source_column, output_column in (
        ("source_available_at_utc", "max_source_available_at_utc"),
        ("retrieved_at_utc", "max_retrieved_at_utc"),
        ("available_at_utc", "max_available_at_utc"),
    ):
        maximum = frame[source_column].max()
        result[output_column] = (
            None if pd.isna(maximum)
            else maximum.isoformat().replace("+00:00", "Z")
        )
    return result


def _eligible_grid_mapping_sha256(
    grid_version: str,
    forest_threshold: float,
    eligible: pd.DataFrame,
    grid_definition: dict[str, float],
) -> str:
    cells = [
        {
            "grid_id": str(row.grid_id),
            "weather_grid_id": str(row.weather_grid_id),
            "ix": int(row.ix),
            "iy": int(row.iy),
        }
        for row in eligible.sort_values("grid_id", kind="stable").itertuples(index=False)
    ]
    payload = {
        "grid_version": grid_version,
        "forest_threshold": forest_threshold,
        "grid_definition": {
            "origin_x_m": grid_definition["grid_origin_x_m"],
            "origin_y_m": grid_definition["grid_origin_y_m"],
            "size_m": grid_definition["grid_size_m"],
        },
        "eligible_cells": cells,
    }
    canonical = json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _aggregate(values: pd.Series, operation: str) -> float:
    finite = values[np.isfinite(values)]
    if finite.empty:
        return math.nan
    if operation == "mean":
        return float(finite.mean())
    if operation == "max":
        return float(finite.max())
    if operation == "min":
        return float(finite.min())
    if operation == "sum":
        return float(finite.sum())
    raise CombinedV2FeatureError("combined_v2_aggregation_unsupported")


def _haversine_km(lat1: float, lon1: float, lat2: np.ndarray, lon2: np.ndarray) -> np.ndarray:
    lat1_rad = math.radians(lat1)
    lat2_rad = np.radians(lat2.astype("float64"))
    delta_lat = lat2_rad - lat1_rad
    delta_lon = np.radians(lon2.astype("float64") - lon1)
    hav = (
        np.sin(delta_lat / 2.0) ** 2
        + math.cos(lat1_rad) * np.cos(lat2_rad) * np.sin(delta_lon / 2.0) ** 2
    )
    return 2.0 * EARTH_MEAN_RADIUS_KM * np.arcsin(np.sqrt(np.clip(hav, 0.0, 1.0)))


def build_features_from_verified_sources(
    *,
    issue_time_utc: str,
    gold_grid: pd.DataFrame,
    observed_weather_hourly: pd.DataFrame,
    forecast_weather_hourly: pd.DataFrame,
    fire_history_detections: pd.DataFrame,
    source_pins: dict[str, str],
    source_evidence: dict[str, dict[str, Any]],
    forest_threshold: float,
    expected_eligible_cells: int | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build one issue-time feature table in memory from already verified inputs.

    ``source_evidence`` and all input artifacts must come from a caller that has
    verified the component manifests, hashes, provider/clock attestations and
    Gold outputs. This transformation independently checks row-level UTC/as-of,
    completeness, windows, join keys and feature values. It never writes data.
    """
    try:
        issue_time_utc = contracts.canonical_combined_issue_time(issue_time_utc)
    except ValueError as error:
        raise CombinedV2FeatureError(str(error)) from error
    issue_time = _utc_timestamp(issue_time_utc, "issue_time_invalid")
    try:
        threshold = float(forest_threshold)
    except (OverflowError, TypeError, ValueError) as error:
        raise CombinedV2FeatureError("gold_forest_threshold_invalid") from error
    if not math.isfinite(threshold) or not 0.0 <= threshold <= 1.0:
        raise CombinedV2FeatureError("gold_forest_threshold_invalid")
    if (expected_eligible_cells is not None
            and (not isinstance(expected_eligible_cells, int)
                 or isinstance(expected_eligible_cells, bool)
                 or expected_eligible_cells < 1)):
        raise CombinedV2FeatureError("gold_expected_eligible_count_invalid")
    fire_history_complete = _validate_component_evidence(
        source_pins, source_evidence, issue_time,
    )
    try:
        feature_snapshot_id = contracts.combined_feature_snapshot_id(
            issue_time.isoformat().replace("+00:00", "Z"), source_pins,
        )
    except (TypeError, ValueError) as error:
        raise CombinedV2FeatureError("combined_v2_feature_snapshot_invalid") from error

    grid = _require_columns(
        gold_grid,
        {
            "grid_id", "grid_version", "weather_grid_id", "ix", "iy",
            "grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m",
            "forest_fraction",
            "elevation_center_m", "slope_estimate_deg", "center_lat", "center_lon",
        },
        "gold_grid_schema_invalid",
    )
    if grid.empty or grid["grid_id"].isna().any() or grid["grid_id"].duplicated().any():
        raise CombinedV2FeatureError("gold_grid_identity_invalid")
    grid["grid_id"] = grid["grid_id"].astype("string")
    grid["grid_version"] = grid["grid_version"].astype("string")
    grid["weather_grid_id"] = grid["weather_grid_id"].astype("string")
    if grid[["grid_id", "grid_version", "weather_grid_id"]].isna().any().any():
        raise CombinedV2FeatureError("gold_grid_weather_mapping_missing")
    if grid["grid_id"].duplicated().any():
        raise CombinedV2FeatureError("gold_grid_identity_invalid")
    gold_grid_version = source_evidence["gold"].get("grid_version")
    if (not isinstance(gold_grid_version, str) or not gold_grid_version.strip()
            or grid["grid_version"].nunique() != 1
            or grid["grid_version"].iloc[0] != gold_grid_version):
        raise CombinedV2FeatureError("gold_grid_version_mismatch")
    grid_definition: dict[str, float] = {}
    for column, evidence_key in (
        ("grid_origin_x_m", "grid_origin_x_m"),
        ("grid_origin_y_m", "grid_origin_y_m"),
        ("spatial_resolution_m", "grid_size_m"),
    ):
        values = _finite_series(grid, column)
        raw_expected = source_evidence["gold"].get(evidence_key)
        if (isinstance(raw_expected, bool)
                or not isinstance(raw_expected, (int, float))
                or not math.isfinite(float(raw_expected))
                or values.isna().any() or values.nunique() != 1
                or float(values.iloc[0]) != float(raw_expected)):
            raise CombinedV2FeatureError("gold_grid_definition_mismatch")
        grid_definition[evidence_key] = float(raw_expected)
        grid[column] = values
    if grid_definition["grid_size_m"] <= 0:
        raise CombinedV2FeatureError("gold_grid_size_m_invalid")
    for column in ("ix", "iy"):
        values = pd.to_numeric(grid[column], errors="coerce")
        if values.isna().any() or not np.isfinite(values).all() or values.mod(1).ne(0).any():
            raise CombinedV2FeatureError("gold_grid_index_invalid")
        grid[column] = values.astype("int64")
    if grid.duplicated(["ix", "iy"]).any():
        raise CombinedV2FeatureError("gold_grid_index_duplicate")
    for column in ("forest_fraction", "elevation_center_m", "slope_estimate_deg", "center_lat", "center_lon"):
        grid[column] = _finite_series(grid, column)
    if grid[[
        "forest_fraction", "elevation_center_m", "slope_estimate_deg",
        "center_lat", "center_lon",
    ]].isna().any().any():
        raise CombinedV2FeatureError("gold_grid_static_feature_invalid")
    if (grid["forest_fraction"].lt(0).any() or grid["forest_fraction"].gt(1).any()
            or grid["center_lat"].lt(-90).any() or grid["center_lat"].gt(90).any()
            or grid["center_lon"].lt(-180).any() or grid["center_lon"].gt(180).any()):
        raise CombinedV2FeatureError("gold_grid_static_value_out_of_range")
    eligible = grid.loc[grid["forest_fraction"] >= threshold].copy()
    if eligible.empty:
        raise CombinedV2FeatureError("gold_grid_no_eligible_cells")
    if expected_eligible_cells is not None and len(eligible) != expected_eligible_cells:
        raise CombinedV2FeatureError("gold_grid_eligible_cell_count_mismatch")
    gold_evidence = source_evidence["gold"]
    gold_threshold_value = gold_evidence.get("forest_threshold")
    try:
        pinned_threshold = float(gold_threshold_value)
    except (OverflowError, TypeError, ValueError) as error:
        raise CombinedV2FeatureError("gold_forest_threshold_evidence_invalid") from error
    eligible_grid_count = gold_evidence.get("eligible_grid_count")
    if (isinstance(gold_threshold_value, bool)
            or not math.isfinite(pinned_threshold) or pinned_threshold != threshold
            or not isinstance(eligible_grid_count, int)
            or isinstance(eligible_grid_count, bool)
            or eligible_grid_count != len(eligible)):
        raise CombinedV2FeatureError("gold_grid_eligibility_policy_mismatch")
    if gold_evidence.get("crs") != GOLD_GRID_CRS:
        raise CombinedV2FeatureError("gold_grid_crs_mismatch")
    if gold_evidence.get("static_layer_asof_status") != "eligible":
        raise CombinedV2FeatureError("gold_static_layer_asof_unproven")
    static_layer_release = _utc_timestamp(
        gold_evidence.get("static_layer_release_upper_bound_utc"),
        "gold_static_layer_release_invalid",
    )
    if static_layer_release > issue_time:
        raise CombinedV2FeatureError("gold_static_layer_released_after_issue")
    eligible_mapping_sha256 = _eligible_grid_mapping_sha256(
        gold_grid_version, threshold, eligible, grid_definition,
    )
    if gold_evidence.get("eligible_grid_mapping_sha256") != eligible_mapping_sha256:
        raise CombinedV2FeatureError("gold_eligible_grid_mapping_hash_mismatch")
    required_weather_ids = set(eligible["weather_grid_id"].astype(str))
    gold_weather_ids = set(grid["weather_grid_id"].astype(str))

    observed = _require_columns(
        observed_weather_hourly,
        {
            "weather_grid_id", "valid_time_utc", "source_available_at_utc",
            "retrieved_at_utc", "available_at_utc", "availability_method",
            *OBSERVED_WEATHER_COLUMNS,
        },
        "historical_weather_schema_invalid",
    )
    observed["weather_grid_id"] = observed["weather_grid_id"].astype("string")
    observed["valid_time_utc"] = _utc_series(
        observed, "valid_time_utc", "historical_weather_valid_time_invalid",
    )
    obs_start = issue_time - pd.Timedelta(days=7)
    observed = observed.loc[
        observed["valid_time_utc"].ge(obs_start)
        & observed["valid_time_utc"].lt(issue_time)
        & observed["weather_grid_id"].astype(str).isin(required_weather_ids)
    ].copy()
    _record_availability(
        observed, issue_time=issue_time, source_name="historical_weather",
        evidence=source_evidence["historical_weather"],
    )
    if observed.duplicated(["weather_grid_id", "valid_time_utc"]).any():
        raise CombinedV2FeatureError("historical_weather_duplicate_hour")
    expected_observed_times = set(pd.date_range(
        issue_time - pd.Timedelta(days=7), periods=168, freq="h", tz="UTC",
    ))
    if not set(observed["valid_time_utc"]).issubset(expected_observed_times):
        raise CombinedV2FeatureError("historical_weather_non_hourly_valid_time")
    for column in OBSERVED_WEATHER_COLUMNS:
        observed[column] = _finite_series(observed, column)

    forecast = _require_columns(
        forecast_weather_hourly,
        {
            "weather_grid_id", "issue_time_utc", "valid_time_utc", "source_available_at_utc",
            "retrieved_at_utc", "available_at_utc", "availability_method",
            *FORECAST_WEATHER_COLUMNS,
        },
        "forecast_weather_schema_invalid",
    )
    forecast["weather_grid_id"] = forecast["weather_grid_id"].astype("string")
    if (forecast["weather_grid_id"].isna().any()
            or forecast["weather_grid_id"].str.len().eq(0).any()):
        raise CombinedV2FeatureError("forecast_weather_grid_id_invalid")
    forecast["issue_time_utc"] = _utc_series(
        forecast, "issue_time_utc", "forecast_row_issue_time_invalid",
    )
    if not forecast["issue_time_utc"].eq(issue_time).all():
        raise CombinedV2FeatureError("forecast_row_issue_time_mismatch")
    forecast["valid_time_utc"] = _utc_series(
        forecast, "valid_time_utc", "forecast_valid_time_invalid",
    )
    target_end = issue_time + pd.Timedelta(hours=FORECAST_HOURS)
    if (forecast["valid_time_utc"].lt(issue_time).any()
            or forecast["valid_time_utc"].ge(target_end).any()):
        raise CombinedV2FeatureError("forecast_valid_time_outside_target_window")
    if not set(forecast["weather_grid_id"].astype(str)).issubset(gold_weather_ids):
        raise CombinedV2FeatureError("forecast_weather_grid_not_in_gold")
    _record_availability(
        forecast, issue_time=issue_time, source_name="forecast_weather",
        evidence=source_evidence["forecast"], enforce_issue_time=False,
    )
    contributing_forecast = forecast.loc[
        forecast["weather_grid_id"].astype(str).isin(required_weather_ids)
    ]
    if contributing_forecast["available_at_utc"].gt(issue_time).any():
        raise CombinedV2FeatureError("forecast_weather_available_after_issue")
    if forecast.duplicated(["weather_grid_id", "valid_time_utc"]).any():
        raise CombinedV2FeatureError("forecast_weather_duplicate_hour")
    for column in FORECAST_WEATHER_COLUMNS:
        forecast[column] = _finite_series(forecast, column)
    expected_forecast_times = pd.date_range(
        issue_time, periods=FORECAST_HOURS, freq="h", tz="UTC",
    )

    fire = _require_columns(
        fire_history_detections,
        {
            "detection_id", "grid_id", "latitude", "longitude", "event_time_utc",
            "source_available_at_utc", "retrieved_at_utc", "available_at_utc",
            "availability_method",
        },
        "fire_history_schema_invalid",
    )
    if fire["detection_id"].isna().any() or fire["detection_id"].duplicated().any():
        raise CombinedV2FeatureError("fire_history_detection_identity_invalid")
    fire["grid_id"] = fire["grid_id"].astype("string")
    if fire["grid_id"].isna().any() or fire["grid_id"].str.len().eq(0).any():
        raise CombinedV2FeatureError("fire_history_grid_id_invalid")
    fire["event_time_utc"] = _utc_series(
        fire, "event_time_utc", "fire_history_event_time_invalid",
    )
    fire_start = issue_time - pd.Timedelta(days=7)
    fire = fire.loc[
        fire["event_time_utc"].ge(fire_start)
        & fire["event_time_utc"].lt(issue_time)
    ].copy()
    _record_availability(
        fire, issue_time=issue_time, source_name="fire_history",
        evidence=source_evidence["fire_history"],
    )
    fire["latitude"] = _finite_series(fire, "latitude")
    fire["longitude"] = _finite_series(fire, "longitude")
    if (fire["latitude"].isna().any() or fire["longitude"].isna().any()
            or fire["latitude"].lt(-90).any() or fire["latitude"].gt(90).any()
            or fire["longitude"].lt(-180).any() or fire["longitude"].gt(180).any()):
        raise CombinedV2FeatureError("fire_history_coordinates_invalid")
    gold_grid_ids = set(grid["grid_id"].astype(str))
    if not set(fire["grid_id"].astype(str)).issubset(gold_grid_ids):
        raise CombinedV2FeatureError("fire_history_grid_not_in_gold")
    if not fire.empty:
        try:
            from pyproj import Transformer
            coordinate_transform = Transformer.from_crs(
                "EPSG:4326", GOLD_GRID_CRS, always_xy=True,
            )
        except Exception as error:
            raise CombinedV2FeatureError(
                "fire_history_coordinate_transform_unavailable",
            ) from error
        projected_x, projected_y = coordinate_transform.transform(
            fire["longitude"].to_numpy(dtype="float64"),
            fire["latitude"].to_numpy(dtype="float64"),
        )
        if not np.isfinite(projected_x).all() or not np.isfinite(projected_y).all():
            raise CombinedV2FeatureError("fire_history_projected_coordinate_invalid")
        cell_ix = np.floor(
            (projected_x - grid_definition["grid_origin_x_m"])
            / grid_definition["grid_size_m"]
        ).astype("int64")
        cell_iy = np.floor(
            (projected_y - grid_definition["grid_origin_y_m"])
            / grid_definition["grid_size_m"]
        ).astype("int64")
        grid_index_to_id = {
            (int(cell.ix), int(cell.iy)): str(cell.grid_id)
            for cell in grid.itertuples(index=False)
        }
        mapped_grid_ids = [
            grid_index_to_id.get((int(ix), int(iy)))
            for ix, iy in zip(cell_ix, cell_iy)
        ]
        if mapped_grid_ids != fire["grid_id"].astype(str).tolist():
            raise CombinedV2FeatureError("fire_history_coordinate_grid_mismatch")

    forecast_by_location: dict[str, pd.DataFrame] = {}
    for weather_id in required_weather_ids:
        group = forecast.loc[forecast["weather_grid_id"].astype(str) == weather_id].copy()
        if (len(group) == FORECAST_HOURS
                and set(group["valid_time_utc"]) == set(expected_forecast_times)):
            forecast_by_location[weather_id] = group.sort_values("valid_time_utc")
    observed_by_location = {
        str(weather_id): group.sort_values("valid_time_utc")
        for weather_id, group in observed.groupby("weather_grid_id", sort=False)
    }
    events_1d = fire.loc[
        fire["event_time_utc"].ge(issue_time - pd.Timedelta(hours=24))
    ]
    day_of_year = issue_time.dayofyear
    is_leap_year = issue_time.is_leap_year
    days_in_year = 366 if is_leap_year else 365
    angle = 2.0 * math.pi * (day_of_year - 1) / days_in_year

    rows: list[dict[str, Any]] = []
    for cell in eligible.sort_values("grid_id", kind="stable").itertuples(index=False):
        weather_id = str(cell.weather_grid_id)
        row: dict[str, Any] = {
            "grid_id": str(cell.grid_id),
            "issue_time_utc": issue_time,
            "feature_snapshot_id": feature_snapshot_id,
            "source_vintage_id": source_pins["source_vintage_id"],
            "historical_weather_vintage_id": source_pins["historical_weather_vintage_id"],
            "fire_history_vintage_id": source_pins["fire_history_vintage_id"],
            "gold_run_id": source_pins["gold_run_id"],
            "forest_fraction": float(cell.forest_fraction),
            "elevation_center_m": float(cell.elevation_center_m),
            "slope_estimate_deg": float(cell.slope_estimate_deg),
            "day_of_year_sin": math.sin(angle),
            "day_of_year_cos": math.cos(angle),
            "target_start_utc": issue_time,
            "target_end_exclusive_utc": target_end,
            "weather_coverage_24h": 0.0,
            "weather_coverage_7d": 0.0,
            "fire_source_status": (
                "verified_complete" if fire_history_complete else "verified_incomplete"
            ),
            "availability_provenance": {},
            "availability_method": {
                name: source_evidence[name]["availability_method"]
                for name in SOURCE_PIN_FIELDS
            },
            "source_asof_status": "verified",
            "is_synthetic": False,
            "candidate_status": "prospective_unlabeled_candidate",
        }
        missing: list[str] = []
        fire_contributing_events = fire.iloc[0:0].copy()
        observed_group = observed_by_location.get(weather_id)
        coverage_by_window: dict[str, list[float]] = {"prev24h": [], "prev7d": []}
        coverage_percent_by_variable: dict[str, dict[str, float]] = {
            "prev24h": {name: 0.0 for name in OBSERVED_WEATHER_SOURCE_COLUMNS},
            "prev7d": {name: 0.0 for name in OBSERVED_7D_WEATHER_SOURCE_COLUMNS},
        }
        if observed_group is None:
            missing.extend(name for name, (_, _, _) in OBSERVED_AGGREGATIONS.items())
        else:
            window_group = {
                "prev24h": observed_group.loc[
                    observed_group["valid_time_utc"].ge(issue_time - pd.Timedelta(hours=24))
                ],
                "prev7d": observed_group,
            }
            expected_samples = {"prev24h": 24, "prev7d": 168}
            for feature, (source_column, operation, window) in OBSERVED_AGGREGATIONS.items():
                group = window_group[window]
                numeric = group[source_column]
                finite = numeric[np.isfinite(numeric)]
                coverage_percent = 100.0 * len(finite) / expected_samples[window]
                coverage_by_window[window].append(coverage_percent)
                coverage_percent_by_variable[window][source_column] = coverage_percent
                minimum = math.ceil(WEATHER_COVERAGE_MINIMUM * expected_samples[window])
                if len(finite) < minimum:
                    row[feature] = math.nan
                    missing.append(feature)
                elif window == "prev7d" and len(finite) < expected_samples[window]:
                    # Never publish a partial seven-day aggregate. The separately
                    # versioned train-only adapter may fill this null after splitting.
                    row[feature] = math.nan
                    missing.append(feature)
                else:
                    row[feature] = _aggregate(numeric, operation)
        row["weather_coverage_24h"] = min(coverage_by_window["prev24h"], default=0.0)
        row["weather_coverage_7d"] = min(coverage_by_window["prev7d"], default=0.0)
        row["weather_variable_coverage_24h"] = coverage_percent_by_variable["prev24h"]
        row["weather_variable_coverage_7d"] = coverage_percent_by_variable["prev7d"]

        forecast_group = forecast_by_location.get(weather_id)
        for feature, (source_column, operation) in FORECAST_AGGREGATIONS.items():
            if forecast_group is None:
                row[feature] = math.nan
                missing.append(feature)
                continue
            values = forecast_group[source_column]
            if values.isna().any():
                row[feature] = math.nan
                missing.append(feature)
            else:
                row[feature] = _aggregate(values, operation)

        if fire_history_complete:
            cell_events_7d = fire.loc[
                fire["grid_id"].astype(str) == str(cell.grid_id)
            ]
            cell_events_1d = events_1d.loc[
                events_1d["grid_id"].astype(str) == str(cell.grid_id)
            ]
            row["detection_count_1d"] = float(len(cell_events_1d))
            row["detection_count_7d"] = float(len(cell_events_7d))
            other_events = fire.loc[
                fire["grid_id"].astype(str) != str(cell.grid_id)
            ]
            if other_events.empty:
                row["neighbor_detection_count_7d"] = 0.0
                neighbor_events = other_events
            else:
                distances = _haversine_km(
                    float(cell.center_lat), float(cell.center_lon),
                    other_events["latitude"].to_numpy(dtype="float64"),
                    other_events["longitude"].to_numpy(dtype="float64"),
                )
                row["neighbor_detection_count_7d"] = float(
                    np.count_nonzero(distances <= NEIGHBOR_RADIUS_KM)
                )
                neighbor_events = other_events.loc[
                    distances <= NEIGHBOR_RADIUS_KM
                ]
            fire_contributing_events = pd.concat(
                [cell_events_7d, neighbor_events], ignore_index=True,
            )
        else:
            row["detection_count_1d"] = math.nan
            row["detection_count_7d"] = math.nan
            row["neighbor_detection_count_7d"] = math.nan
            missing.extend((
                "detection_count_1d", "detection_count_7d",
                "neighbor_detection_count_7d",
            ))

        row["availability_provenance"] = {
            "gold": _availability_provenance(
                None, evidence=source_evidence["gold"],
                component_record_count=1,
            ),
            "historical_weather": _availability_provenance(
                observed_group, evidence=source_evidence["historical_weather"],
            ),
            "forecast_weather": _availability_provenance(
                forecast_group, evidence=source_evidence["forecast"],
            ),
            "fire_history": _availability_provenance(
                fire_contributing_events if fire_history_complete else None,
                evidence=source_evidence["fire_history"],
            ),
        }
        row["missing_features"] = sorted(set(missing))
        row["data_status"] = "insufficient_data" if missing else "ready"
        if not missing:
            row["reason_code"] = None
        elif not fire_history_complete:
            row["reason_code"] = "v3_fire_history_snapshot_incomplete"
        elif (
            set(missing).issubset(OBSERVED_7D_IMPUTABLE_FEATURES)
            and all(
                90.0 <= coverage_percent_by_variable["prev7d"][
                    OBSERVED_7D_IMPUTABLE_FEATURES[feature]
                ] < 100.0
                for feature in missing
            )
        ):
            row["reason_code"] = "v3_weather_7d_gap_train_imputable"
        else:
            row["reason_code"] = "v3_required_features_missing_or_below_coverage"
        for predictor in contracts.COMBINED_PREDICTOR_COLUMNS:
            value = row.get(predictor)
            if value is None:
                raise CombinedV2FeatureError(
                    f"combined_v2_predictor_not_derived_{predictor}"
                )
            try:
                numeric_value = float(value)
            except (TypeError, ValueError) as error:
                raise CombinedV2FeatureError(
                    f"combined_v2_predictor_not_numeric_{predictor}"
                ) from error
            if math.isfinite(numeric_value):
                row[predictor] = np.float32(numeric_value)
            else:
                row[predictor] = np.float32(np.nan)
                if predictor not in missing:
                    row["missing_features"].append(predictor)
                    row["missing_features"].sort()
                    row["data_status"] = "insufficient_data"
                    row["reason_code"] = "v3_required_features_missing_or_below_coverage"
        if not fire_history_complete and any(
            feature in row["missing_features"] for feature in (
                "detection_count_1d", "detection_count_7d",
                "neighbor_detection_count_7d",
            )
        ):
            row["reason_code"] = "v3_fire_history_snapshot_incomplete"
        rows.append(row)

    result = pd.DataFrame.from_records(rows)
    result = result.sort_values("grid_id", kind="stable").reset_index(drop=True)
    if result.empty or result["grid_id"].duplicated().any():
        raise CombinedV2FeatureError("combined_v2_candidate_row_identity_invalid")
    predictor_columns = list(contracts.COMBINED_PREDICTOR_COLUMNS)
    for column in predictor_columns:
        result[column] = pd.to_numeric(result[column], errors="coerce").astype("float32")
    if set(result.columns) != set(OUTPUT_COLUMNS):
        raise CombinedV2FeatureError("combined_v2_candidate_output_schema_invalid")
    result = result.reindex(columns=list(OUTPUT_COLUMNS))
    if result[["grid_id", "issue_time_utc", "feature_snapshot_id"]].duplicated().any():
        raise CombinedV2FeatureError("combined_v2_candidate_key_duplicate")
    if result["feature_snapshot_id"].nunique() != 1 or not result[
        "issue_time_utc"
    ].eq(issue_time).all():
        raise CombinedV2FeatureError("combined_v2_candidate_snapshot_cohort_invalid")
    ready_rows = int(result["data_status"].eq("ready").sum())
    summary = {
        "schema_version": 1,
        "candidate_status": "feature_table_built_in_memory",
        "feature_contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": contracts.COMBINED_FEATURE_CONTRACT_SHA256,
        "label_contract_id": contracts.LABEL_CONTRACT_ID,
        "label_contract_sha256": contracts.LABEL_CONTRACT_SHA256,
        "issue_time_utc": issue_time.isoformat().replace("+00:00", "Z"),
        "feature_snapshot_id": feature_snapshot_id,
        "gold_grid_metadata": {
            "grid_version": gold_grid_version,
            "crs": gold_evidence["crs"],
            "forest_threshold": threshold,
            "eligible_grid_count": int(len(eligible)),
            "eligible_grid_mapping_sha256": eligible_mapping_sha256,
            "static_layer_release_upper_bound_utc": static_layer_release.isoformat().replace(
                "+00:00", "Z",
            ),
        },
        "component_lineage": {
            source_name: {
                "source_id": source_evidence[source_name]["source_id"],
                "manifest_sha256": source_evidence[source_name]["manifest_sha256"],
                "artifact_sha256": source_evidence[source_name]["artifact_sha256"],
                "presence": source_evidence[source_name]["presence"],
                "integrity": source_evidence[source_name]["integrity"],
                "asof": source_evidence[source_name]["asof"],
                "coverage": source_evidence[source_name]["coverage"],
                "availability_method": source_evidence[source_name]["availability_method"],
                "component_available_at_utc": _utc_timestamp(
                    source_evidence[source_name]["available_at_utc"],
                    f"{source_name}_available_at_invalid",
                ).isoformat().replace("+00:00", "Z"),
                "attestation_sha256": source_evidence[source_name]["attestation_sha256"],
                "fire_snapshot_complete": (
                    fire_history_complete if source_name == "fire_history" else None
                ),
            }
            for source_name in SOURCE_PIN_FIELDS
        },
        "predictor_columns": predictor_columns,
        "row_count": int(len(result)),
        "ready_row_count": ready_rows,
        "insufficient_data_row_count": int(len(result) - ready_rows),
        "training_ready": False,
        "labels_attached": False,
        "writes_performed": False,
        "provider_requests_performed": False,
    }
    return result, summary
