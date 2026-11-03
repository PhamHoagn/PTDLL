"""Versioned prospective forecast features and matured-label semantics."""
from __future__ import annotations

import hashlib
import json
import math
import os
import stat
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
CONTRACT_ROOT = ROOT / "contracts"
FEATURE_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v1.json"
LABEL_CONTRACT_PATH = CONTRACT_ROOT / "firms_matured_cell_window_event_24h_v1.json"
COMBINED_FEATURE_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v3_combined.json"
COMBINED_FEATURE_CONTRACT_ID = "wildfire_operational_forecast_24h_v3_combined"
PREDICTION_OUTPUT_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_prediction_output_v1.json"
PREDICTION_OUTPUT_CONTRACT_ID = "wildfire_prediction_output_v1"
RISK_THRESHOLD_POLICY_PATH = CONTRACT_ROOT / "wildfire_risk_threshold_policy_v1.json"
RISK_THRESHOLD_POLICY_ID = "wildfire_risk_threshold_policy_v1"
COMBINED_FEATURE_CONTRACT_SHA256 = "78cb662bf3ea5dc21298efa3691b7cc4d5be38df3f5903a927e3995033fb4cce"
COMBINED_ISSUE_SCHEDULE = {
    "frequency": "once_daily",
    "scheduled_time_utc": "00:00:00",
    "timezone": "UTC",
    "precision": "whole_seconds",
    "late_publication_rule": (
        "retain_scheduled_issue_time_utc_and_record_actual_published_at_utc_and_delay"
    ),
    "daily_success_completeness": (
        "must_be_proven_separately_by_run_ledger_or_scheduler_evidence"
    ),
}
COMBINED_PREDICTOR_COLUMNS = (
    "forest_fraction", "elevation_center_m", "slope_estimate_deg",
    "observed_temperature_mean_prev24h_c", "observed_temperature_max_prev24h_c",
    "observed_humidity_mean_prev24h_pct", "observed_humidity_min_prev24h_pct",
    "observed_precipitation_sum_prev24h_mm", "observed_wind_speed_mean_prev24h_ms",
    "observed_wind_speed_max_prev24h_ms", "observed_precipitation_sum_prev7d_mm",
    "observed_temperature_mean_prev7d_c", "observed_humidity_mean_prev7d_pct",
    "forecast_temperature_mean_next24h_c", "forecast_temperature_max_next24h_c",
    "forecast_temperature_min_next24h_c", "forecast_relative_humidity_mean_next24h_pct",
    "forecast_relative_humidity_min_next24h_pct", "forecast_precipitation_sum_next24h_mm",
    "forecast_wind_speed_mean_next24h_ms", "forecast_wind_speed_max_next24h_ms",
    "detection_count_1d", "detection_count_7d", "neighbor_detection_count_7d",
    "day_of_year_sin", "day_of_year_cos",
)
COMBINED_SNAPSHOT_COMPONENT_FIELDS = (
    "source_vintage_id", "source_manifest_sha256", "forecast_artifact_sha256",
    "historical_weather_vintage_id", "historical_weather_manifest_sha256",
    "historical_weather_artifact_sha256", "fire_history_vintage_id",
    "fire_history_manifest_sha256", "fire_history_artifact_sha256", "gold_run_id",
    "gold_manifest_sha256", "gold_grid_sha256",
)
COMBINED_SNAPSHOT_HASH_FIELDS = {
    "source_manifest_sha256", "forecast_artifact_sha256",
    "historical_weather_manifest_sha256", "historical_weather_artifact_sha256",
    "fire_history_manifest_sha256", "fire_history_artifact_sha256",
    "gold_manifest_sha256", "gold_grid_sha256",
}
MAX_CONTRACT_BYTES = 256 * 1024
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)

RUN_RECORD_FIELD_TYPES = {
    "forecast_run_id": "string",
    "issue_time_utc": "date-time-utc",
    "valid_end_utc": "date-time-utc",
    "revision": "positive-integer",
    "run_mode": "prospective_forecast-or-historical_replay",
    "model_version": "string",
    "feature_version": "string",
    "snapshot_id": "string",
    "source_vintage_id": "string",
    "grid_version": "string",
    "run_status": "blocked-running-failed-published",
    "deployment_scope": "research_only-or-operational_approved",
    "serving_status": "not_served-or-served",
    "source_asof_status": "declared-enum-from-semantics",
    "risk_threshold_policy": "object-with-validated-policy-pins",
    "expected_cell_count": "non-negative-integer",
    "scored_cell_count": "non-negative-integer",
    "insufficient_cell_count": "non-negative-integer",
    "started_at_utc": "date-time-utc",
    "published_at_utc": "date-time-utc-or-null",
    "error_code": "string-or-null",
    "lineage": "object-with-required-pins",
}
CELL_RECORD_FIELD_TYPES = {
    "forecast_run_id": "string",
    "grid_version": "string",
    "grid_id": "string",
    "issue_time_utc": "date-time-utc",
    "valid_end_utc": "date-time-utc",
    "source_vintage_id": "string",
    "risk_score": "finite-number-0-through-1-or-null",
    "risk_level": "low-medium-high-or-null",
    "data_status": "scored-or-insufficient_data",
    "reason_code": "non-empty-string-or-null",
    "model_version": "string",
    "feature_version": "string",
    "snapshot_id": "string",
    "feature_row_hash": "sha256-hex",
    "principal_features": "object-from-pinned-feature-contract",
    "geometry": "GeoJSON-geometry-EPSG-4326",
}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def canonical_combined_issue_time(value: Any) -> str:
    """Normalize a v3 issue time and enforce the pinned daily 00:00 UTC schedule."""
    raw = value if isinstance(value, str) else getattr(value, "isoformat", lambda: None)()
    if not isinstance(raw, str) or not raw or raw.strip() != raw:
        raise ValueError("combined_issue_time_invalid")
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except (OverflowError, TypeError, ValueError) as error:
        raise ValueError("combined_issue_time_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(None):
        raise ValueError("combined_issue_time_must_be_explicit_utc")
    parsed = parsed.astimezone(timezone.utc)
    if parsed.microsecond:
        raise ValueError("combined_issue_time_precision_invalid")
    if (parsed.hour, parsed.minute, parsed.second) != (0, 0, 0):
        raise ValueError("combined_issue_time_off_schedule")
    return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")


def combined_feature_snapshot_id(
    issue_time_utc: str,
    component_pins: dict[str, str],
) -> str:
    """Derive the v3 snapshot ID from pinned component identities and hashes."""
    if not isinstance(issue_time_utc, str) or not issue_time_utc.endswith("Z"):
        raise ValueError("combined_snapshot_issue_time_must_be_utc_z")
    try:
        parsed_issue_time = datetime.fromisoformat(
            issue_time_utc[:-1] + "+00:00"
        )
    except ValueError as error:
        raise ValueError("combined_snapshot_issue_time_invalid") from error
    if (parsed_issue_time.tzinfo is None
            or parsed_issue_time.utcoffset() != timezone.utc.utcoffset(parsed_issue_time)
            or parsed_issue_time.isoformat().replace("+00:00", "Z") != issue_time_utc):
        raise ValueError("combined_snapshot_issue_time_not_canonical_utc")
    if not isinstance(component_pins, dict) or set(component_pins) != set(
        COMBINED_SNAPSHOT_COMPONENT_FIELDS
    ):
        raise ValueError("combined_snapshot_component_pins_incomplete")
    for field, value in component_pins.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"combined_snapshot_component_value_invalid_{field}")
        if field in COMBINED_SNAPSHOT_HASH_FIELDS and (
            len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
        ):
            raise ValueError(f"combined_snapshot_component_hash_invalid_{field}")
    payload = {
        "contract_id": COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": COMBINED_FEATURE_CONTRACT_SHA256,
        "issue_time_utc": issue_time_utc,
        "components": component_pins,
    }
    canonical_payload = json.dumps(
        payload, ensure_ascii=False, allow_nan=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    domain_separator = b"wildfire-combined-v3-feature-snapshot-v1\n"
    return hashlib.sha256(domain_separator + canonical_payload).hexdigest()


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("prospective_contract_duplicate_key")
        result[key] = value
    return result


def _confined_contract_path(path: Path) -> Path:
    root = ROOT.resolve()
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise ValueError("prospective_contract_outside_project") from error
    current = root
    for part in relative.parts:
        current = current / part
        info = current.lstat()
        if (stat.S_ISLNK(info.st_mode)
                or bool(getattr(info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)):
            raise ValueError("prospective_contract_reparse_point_forbidden")
        resolved = current.resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise ValueError("prospective_contract_outside_project")
    resolved_path = absolute.resolve(strict=True)
    if (resolved_path == root or not resolved_path.is_relative_to(root)
            or not resolved_path.is_file()):
        raise ValueError("prospective_contract_path_invalid")
    return resolved_path


def _read_contract_record(path: Path, expected_id: str) -> tuple[dict[str, Any], str]:
    confined_path = _confined_contract_path(path)
    with confined_path.open("rb") as stream:
        raw = stream.read(MAX_CONTRACT_BYTES + 1)
    if len(raw) > MAX_CONTRACT_BYTES:
        raise ValueError(f"prospective_contract_too_large:{confined_path.name}")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    version = value.get("schema_version") if isinstance(value, dict) else None
    if (not isinstance(value, dict)
            or not isinstance(version, int)
            or isinstance(version, bool)
            or version != 1
            or value.get("contract_id") != expected_id):
        raise ValueError(f"prospective_contract_invalid:{confined_path.name}")
    return value, hashlib.sha256(raw).hexdigest()


def _read_contract(path: Path, expected_id: str) -> dict[str, Any]:
    return _read_contract_record(path, expected_id)[0]


FEATURE_CONTRACT = _read_contract(
    FEATURE_CONTRACT_PATH, "wildfire_operational_forecast_24h_v1"
)
LABEL_CONTRACT = _read_contract(
    LABEL_CONTRACT_PATH, "firms_matured_cell_window_event_24h_v1"
)
FEATURE_CONTRACT_ID = str(FEATURE_CONTRACT["contract_id"])
FEATURE_CONTRACT_VERSION = int(FEATURE_CONTRACT["schema_version"])
FEATURE_CONTRACT_SHA256 = _sha256(FEATURE_CONTRACT_PATH)
FEATURE_AVAILABILITY = FEATURE_CONTRACT.get("feature_availability")
FEATURE_AVAILABILITY_SEMANTICS = (
    FEATURE_AVAILABILITY.get("semantics")
    if isinstance(FEATURE_AVAILABILITY, dict) else None
)
LABEL_CONTRACT_ID = str(LABEL_CONTRACT["contract_id"])
LABEL_CONTRACT_SHA256 = _sha256(LABEL_CONTRACT_PATH)
PREDICTOR_COLUMNS = tuple(
    item["name"] for item in (FEATURE_CONTRACT.get("predictors") or [])
    if isinstance(item, dict) and isinstance(item.get("name"), str)
)
REQUIRED_KEY_COLUMNS = tuple(FEATURE_CONTRACT.get("key_columns", []))
_predictor_records = FEATURE_CONTRACT.get("predictors")
if (not isinstance(_predictor_records, list)
        or len(PREDICTOR_COLUMNS) != len(_predictor_records)
        or not PREDICTOR_COLUMNS or len(PREDICTOR_COLUMNS) != len(set(PREDICTOR_COLUMNS))
        or REQUIRED_KEY_COLUMNS != ("grid_id", "issue_time_utc", "source_vintage_id")
        or FEATURE_CONTRACT.get("label_contract_id") != LABEL_CONTRACT["contract_id"]
        or not isinstance(FEATURE_AVAILABILITY, dict)
        or FEATURE_AVAILABILITY.get("required_by") != "issue_time_utc"
        or FEATURE_AVAILABILITY.get("availability_timestamp_column") != "weather_available_at_utc"
        or FEATURE_AVAILABILITY.get("requires_response_received_by_issue_time") is not True
        or FEATURE_AVAILABILITY.get("requires_provider_publication_time_verified") is not False
        or FEATURE_AVAILABILITY.get("local_response_receipt_before_issue_is_sufficient") is not True
        or not isinstance(FEATURE_AVAILABILITY_SEMANTICS, str)
        or not FEATURE_AVAILABILITY_SEMANTICS
        or any(not isinstance(item, dict) or item.get("dtype") != "float32"
               for item in _predictor_records)):
    raise ValueError("prospective_feature_contract_shape_invalid")


def candidate_contract_fields() -> dict[str, Any]:
    """Fields a candidate manifest pins to the exact feature contract file."""
    return {
        "feature_contract_id": FEATURE_CONTRACT_ID,
        "feature_schema_version": FEATURE_CONTRACT_VERSION,
        "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
        "predictor_columns": list(PREDICTOR_COLUMNS),
        "label_contract_id": LABEL_CONTRACT_ID,
        "label_contract_sha256": LABEL_CONTRACT_SHA256,
    }


def candidate_matches_contract(manifest: dict[str, Any]) -> bool:
    schema_version = manifest.get("schema_version")
    weather = manifest.get("weather")
    return (
        isinstance(schema_version, int) and not isinstance(schema_version, bool)
        and schema_version == 1
        and all(manifest.get(key) == value
                for key, value in candidate_contract_fields().items())
        and isinstance(weather, dict)
        and weather.get("response_received_by_issue_time") is True
        and weather.get("availability_semantics") == FEATURE_AVAILABILITY_SEMANTICS
    )


def _field_schema_valid(section: Any, expected_types: dict[str, str]) -> bool:
    if not isinstance(section, dict):
        return False
    required = section.get("required_field_names")
    field_types = section.get("field_type_names")
    fields = section.get("fields")
    return (
        isinstance(required, list)
        and bool(required)
        and all(isinstance(item, str) and item for item in required)
        and required == list(expected_types)
        and isinstance(field_types, dict)
        and field_types == expected_types
        and isinstance(fields, dict)
        and set(fields) == set(expected_types)
    )


def _contains_required_texts(value: Any, required: set[str]) -> bool:
    return (
        isinstance(value, list)
        and all(isinstance(item, str) for item in value)
        and required.issubset(set(value))
    )


def _combined_feature_design_shape_valid(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    windows = value.get("feature_windows")
    expected_windows = {
        "observed_weather_prev24h": {
            "start_inclusive": "issue_time_utc - 24h",
            "end_exclusive": "issue_time_utc",
        },
        "observed_weather_prev7d": {
            "start_inclusive": "issue_time_utc - 7d",
            "end_exclusive": "issue_time_utc",
        },
        "fire_history_prev1d": {
            "start_inclusive": "issue_time_utc - 24h",
            "end_exclusive": "issue_time_utc",
        },
        "fire_history_prev7d": {
            "start_inclusive": "issue_time_utc - 7d",
            "end_exclusive": "issue_time_utc",
        },
        "forecast_weather_next24h": {
            "start_inclusive": "issue_time_utc",
            "end_exclusive": "issue_time_utc + 24h",
        },
    }
    predictors = value.get("predictors")
    predictor_names = (
        [item.get("name") for item in predictors if isinstance(item, dict)]
        if isinstance(predictors, list) else []
    )
    excluded = value.get("excluded_from_predictors")
    required_excluded = {
        "grid_id", "issue_time_utc", "feature_snapshot_id", "available_at_utc",
        "source_available_at_utc", "retrieved_at_utc", "availability_method",
        "label_detection_any", "label_status", "label_available_at_utc",
        "weather_variable_coverage_24h", "weather_variable_coverage_7d",
        "is_synthetic",
    }
    predictor_records_valid = (
        isinstance(predictors, list)
        and len(predictors) == len(COMBINED_PREDICTOR_COLUMNS)
        and predictor_names == list(COMBINED_PREDICTOR_COLUMNS)
        and all(
            isinstance(item, dict)
            and item.get("dtype") == "float32"
            and isinstance(item.get("unit"), str)
            and bool(item.get("unit"))
            for item in predictors
        )
        and predictors[23].get("source") == (
            "as-of FIRMS fire-history events from other grid cells within 10 km of cell center"
        )
        and isinstance(excluded, list)
        and all(isinstance(item, str) for item in excluded)
        and required_excluded.issubset(set(excluded))
        and not set(predictor_names).intersection(excluded)
    )
    optional_predictors = value.get("optional_predictors")
    optional_predictor_names = (
        [item.get("name") for item in optional_predictors if isinstance(item, dict)]
        if isinstance(optional_predictors, list) else []
    )
    optional_predictors_valid = (
        optional_predictor_names == [
            "max_frp_7d", "month", "dominant_land_cover_group",
        ]
        and all(
            isinstance(item, dict)
            and isinstance(item.get("dtype"), str)
            and isinstance(item.get("condition"), str)
            and bool(item.get("condition"))
            for item in optional_predictors
        )
    )

    availability = value.get("availability")
    availability = availability if isinstance(availability, dict) else {}
    expected_methods = [
        "verified_provider_publication",
        "contemporaneous_capture_with_attested_utc_clock",
    ]
    availability_valid = (
        availability.get("feature_record_fields") == [
            "event_time_utc", "source_available_at_utc", "retrieved_at_utc",
            "available_at_utc", "availability_method",
        ]
        and availability.get("source_available_at_utc_nullability") == {
            "verified_provider_publication": "required UTC timestamp",
            "contemporaneous_capture_with_attested_utc_clock": (
                "must be null; never copy retrieved_at_utc or use an "
                "unverified provider timestamp"
            ),
        }
        and availability.get("operational_evidence_methods") == expected_methods
        and availability.get("method_rules") == {
            "verified_provider_publication": (
                "available_at_utc equals the verified publication timestamp for "
                "this exact source vintage"
            ),
            "contemporaneous_capture_with_attested_utc_clock": (
                "source_available_at_utc is null; available_at_utc equals "
                "retrieved_at_utc and the capture-time "
                "UTC clock attestation hash is pinned; capture must be no later "
                "than issue_time_utc"
            ),
        }
        and availability.get("output_provenance") == {
            "field": "availability_provenance",
            "components": [
                "gold", "historical_weather", "forecast_weather", "fire_history",
            ],
            "component_fields": [
                "availability_method", "coverage_status",
                "component_available_at_utc",
                "attestation_sha256", "contributing_record_count",
                "max_source_available_at_utc", "max_retrieved_at_utc",
                "max_available_at_utc",
            ],
            "component_available_at_semantics": (
                "component_available_at_utc is source-vintage-level provenance "
                "and may include noncontributing records; only "
                "max_available_at_utc across contributing records gates derived "
                "predictors, while independently trusted as-of evidence remains "
                "required"
            ),
            "empty_contributor_maxima": (
                "null; keep component identity, availability evidence and "
                "attestation pinned"
            ),
            "unknown_source_publication_maximum": (
                "null for capture-only records when provider publication time "
                "is unknown"
            ),
        }
        and "verified provider publication timestamp" in str(
            availability.get("available_at_semantics", "")
        )
        and "never derive availability from event_time_utc, valid_time" in str(
            availability.get("available_at_semantics", "")
        )
        and "available_at_utc <= issue_time_utc" in str(
            availability.get("issue_time_gate", "")
        )
        and "maximum available_at_utc" in str(
            availability.get("derived_feature_gate", "")
        )
        and "do not use for operational training or scoring" in str(
            availability.get("receipt_only_rule", "")
        )
        and "retrospective_assumed" in str(
            availability.get("retrospective_replay", "")
        )
    )

    local_bundle_interface = value.get("local_bundle_manifest_interface")
    expected_local_bundle_interface = {
        "schema_version": 1,
        "component_kinds": ["historical_weather", "fire_history"],
        "component_roots": {
            "forecast": "data/wildfire_refresh/operational_sources",
            "historical_weather": "data/wildfire_refresh/operational_weather_history",
            "fire_history": "data/wildfire_refresh/operational_fire_history",
            "gold": "data/wildfire_risk",
        },
        "forecast_archive_interface": {
            "schema_version": 2,
            "complete_status": "complete",
            "normalized_artifact_path": "silver/weather_hourly.parquet",
            "row_availability_fields": [
                "source_available_at_utc", "retrieved_at_utc",
                "available_at_utc", "availability_method",
            ],
            "manifest_availability_method_must_match_rows": True,
            "unsupported_receipt_method": (
                "first_successful_local_response_received_at_utc is rejected "
                "with integrity=invalid and asof=unproven; never copy receipt "
                "time into source_available_at_utc or claim an attested capture "
                "clock"
            ),
            "gold_reference_required_fields": ["gold_run_id"],
            "gold_run_id_must_match_explicit_gold_pin": True,
            "receipt_only_or_unverified_publication": (
                "asof=unproven; never promote from a local receipt or manifest boolean"
            ),
        },
        "failed_archive_interface": {
            "schema_version": 1,
            "failed_status": "failed",
            "use_rule": (
                "record failure only; no feature input or source completeness claim"
            ),
        },
        "gold_grid_validation": {
            "required_columns": [
                "grid_id", "grid_version", "weather_grid_id", "ix", "iy",
                "grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m",
                "forest_fraction",
                "elevation_center_m", "slope_estimate_deg", "center_lat", "center_lon",
                "forest_valid_pixels", "forest_treecover_pixels", "forest_coverage_status",
            ],
            "row_invariants": [
                "grid_id unique and non-empty",
                "(ix, iy) unique and integer-valued",
                "grid origin and cell size match the pinned grid manifest",
                "grid_version equals pinned grid version",
                "weather_grid_id non-empty",
                "elevation/slope/coordinates finite",
                "non-null forest_fraction in [0,1]",
                "slope_estimate_deg in [0,90]",
                "latitude in [-90,90]",
                "longitude in [-180,180]",
                "valid/treecover pixel counts are non-negative integers with treecover <= valid",
                "valid_pixels status requires positive valid count and forest_fraction equals treecover/valid",
                "null forest_fraction requires no_valid_classified_pixel and both pixel counts zero; never impute null",
            ],
            "eligible_rule": (
                "non-null forest_fraction >= forest_threshold; null mask rows are "
                "excluded and mark Gold coverage incomplete"
            ),
            "candidate_count_rule": (
                "scanned row count must equal manifest grid.candidate_cells"
            ),
            "coverage_scope": (
                "all candidate cells listed by the pinned Gold manifest; not an "
                "external geographic completeness claim"
            ),
            "eligible_count_rule": (
                "recomputed row count must equal manifest grid.forest_eligible_cells"
            ),
            "mapping_hash_contract": "gold_spatial_weather_mapping_hash_v2",
            "mapping_hash_payload": (
                "grid_version, forest_threshold, grid_definition "
                "{origin_x_m, origin_y_m, size_m}, and eligible_cells sorted by "
                "grid_id/ix/iy; each cell contains grid_id, weather_grid_id, ix, "
                "and iy"
            ),
            "maximum_rows_scanned": 100000,
        },
        "required_top_level_fields": [
            "schema_version", "bundle_id", "component_kind", "status",
            "artifacts", "availability", "coverage",
        ],
        "status_values": ["complete", "incomplete"],
        "artifact_fields": ["role", "path", "format", "sha256", "bytes", "row_count"],
        "artifact_roles": {
            "historical_weather": "normalized_hourly_weather",
            "fire_history": "normalized_fire_history",
        },
        "artifact_format": "parquet",
        "coverage_fields": {
            "historical_weather": [
                "status", "coverage_start_utc", "coverage_end_exclusive_utc",
            ],
            "fire_history": [
                "status", "coverage_start_utc", "coverage_end_exclusive_utc",
                "snapshot_complete_for_region_and_window",
            ],
        },
        "availability_fields": [
            "availability_method", "source_available_at_utc", "retrieved_at_utc",
            "available_at_utc", "attestation_path", "attestation_sha256",
        ],
        "availability_field_nullability": {
            "source_available_at_utc": {
                "verified_provider_publication": "required UTC timestamp",
                "contemporaneous_capture_with_attested_utc_clock": (
                    "must be null"
                ),
            },
        },
        "availability_rule": (
            "artifact and attestation hashes establish integrity only; "
            "source_available_at_utc is null for capture-only records; asof "
            "remains unproven until a separately trusted "
            "verifier validates publication or contemporaneous clock evidence"
        ),
        "path_rule": (
            "artifact and attestation paths are relative to the component bundle "
            "directory and cannot contain absolute paths, drive prefixes, dot "
            "segments, symlinks or reparse points"
        ),
    }
    local_bundle_interface_valid = (
        isinstance(local_bundle_interface, dict)
        and local_bundle_interface == expected_local_bundle_interface
    )

    target = value.get("target")
    target = target if isinstance(target, dict) else {}
    target_window = target.get("window")
    target_window = target_window if isinstance(target_window, dict) else {}
    target_valid = (
        target.get("event") == "FIRMS hotspot detection in the eligible grid cell"
        and target.get("label_contract_id") == LABEL_CONTRACT_ID
        and target.get("label_contract_sha256") == LABEL_CONTRACT_SHA256
        and target.get("unknown_label_policy") == "pending_or_excluded; never map unknown to zero"
        and target_window == {
            "start_inclusive": "issue_time_utc",
            "end_exclusive": "issue_time_utc + 24 hours",
            "timezone": "UTC",
        }
    )

    feature_derivation = value.get("feature_derivation")
    feature_derivation = (
        feature_derivation if isinstance(feature_derivation, dict) else {}
    )
    expected_feature_derivation = {
        "observed_weather_aggregation": {
            "sample_key": ["weather_grid_id", "valid_time_utc"],
            "minimum_valid_hourly_samples": {"prev24h": 22, "prev7d": 152},
            "coverage_formula": (
                "ceil(0.90 * expected_hourly_samples) finite distinct valid_time_utc "
                "values for each required variable independently"
            ),
            "means_maxima_minima": (
                "compute over finite samples in the exact half-open window after "
                "its per-variable coverage threshold is met"
            ),
            "precipitation_sum": (
                "For prev24h, sum finite samples only when the per-variable coverage "
                "threshold is met. For prev7d, sum only all 168 finite expected "
                "samples; when coverage is 90% to less than 100%, emit null for the "
                "7-day aggregate and retain coverage for train-only post-split "
                "imputation; never sum a partial window."
            ),
            "below_threshold": (
                "Below 90% coverage, mark affected weather predictors insufficient_data. "
                "For prev7d at 90% to less than 100%, retain a null candidate predictor "
                "and coverage metadata for the approved train-only imputer; do not "
                "mutate candidate status/artifacts or impute before partitioning. Other "
                "windows remain insufficient_data."
            ),
            "per_variable_coverage_output": {
                "fields": [
                    "weather_variable_coverage_24h", "weather_variable_coverage_7d",
                ],
                "source_variable_keys_by_field": {
                    "weather_variable_coverage_24h": [
                        "temperature_2m_c", "relative_humidity_2m_pct",
                        "precipitation_mm", "wind_speed_10m_ms",
                    ],
                    "weather_variable_coverage_7d": [
                        "temperature_2m_c", "relative_humidity_2m_pct",
                        "precipitation_mm",
                    ],
                },
                "calculation": (
                    "100 * distinct finite expected hourly samples / expected samples, "
                    "independently by variable and window"
                ),
                "role": "audit metadata only; never a predictor",
            },
        },
        "forecast_weather_aggregation": {
            "required_fields": [
                "weather_grid_id", "issue_time_utc", "valid_time_utc",
                "source_available_at_utc", "retrieved_at_utc",
                "available_at_utc", "availability_method",
                "temperature_2m_c", "relative_humidity_2m_pct",
                "precipitation_mm", "wind_speed_10m_ms",
            ],
            "sample_key": ["weather_grid_id", "valid_time_utc"],
            "window": "[issue_time_utc, issue_time_utc + 24h)",
            "required_hours": 24,
            "required_finite_values_per_variable": 24,
            "aggregation_rule": (
                "use only the exact 24 unique contiguous UTC hours; any missing "
                "or non-finite value marks affected cells insufficient_data or "
                "blocks source-wide schema failure"
            ),
        },
        "fire_history_aggregation": {
            "required_fields": [
                "detection_id", "grid_id", "latitude", "longitude",
                "event_time_utc", "source_available_at_utc", "retrieved_at_utc",
                "available_at_utc", "availability_method",
            ],
            "coordinate_to_grid_assignment": (
                "project EPSG:4326 coordinates to the pinned EPSG:6933 grid; "
                "floor relative to the pinned origin and cell size; the resulting "
                "(ix,iy) must resolve to the supplied grid_id in the full Gold "
                "candidate universe"
            ),
            "deduplication": (
                "detection_id must be unique in the pinned source snapshot; "
                "duplicates reject the snapshot"
            ),
            "same_cell_counts": (
                "count unique detections mapped to the same grid_id in the exact "
                "half-open lookback window whose available_at_utc is no later "
                "than issue_time_utc"
            ),
            "neighbor_count": (
                "count unique detections in the previous 7 days from other "
                "grid_ids using haversine distance from detection coordinates "
                "to the target grid center; include only distance <= 10 km and "
                "available_at_utc <= issue_time_utc"
            ),
            "zero_count_rule": (
                "zero is valid only when the pinned FIRMS source snapshot is "
                "complete for the full region and window; a pinned, verified but "
                "incomplete snapshot makes all three fire-history predictors "
                "insufficient_data; a missing or unverifiable fire-history bundle "
                "blocks feature-table creation; never map an incomplete source to zero"
            ),
        },
        "seasonality_encoding": {
            "calendar": "proleptic_gregorian",
            "date_source": "issue_time_utc converted to UTC",
            "days_in_year": "365 in non-leap years and 366 in leap years",
            "angle_radians": "2*pi*(day_of_year - 1)/days_in_year",
            "day_of_year_sin": "sin(angle_radians)",
            "day_of_year_cos": "cos(angle_radians)",
        },
    }
    feature_derivation_valid = feature_derivation == expected_feature_derivation

    keys_valid = (
        value.get("key_columns") == ["grid_id", "issue_time_utc", "feature_snapshot_id"]
        and value.get("row_grain") == (
            "one Gold-eligible forest grid cell per issue time and composite feature "
            "snapshot; at most one composite feature snapshot may appear per "
            "issue_time_utc in a candidate or evaluation cohort"
        )
    )
    snapshot = value.get("composite_snapshot")
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    snapshot_valid = snapshot == {
        "field": "feature_snapshot_id",
        "algorithm": "sha256_domain_separated_v1",
        "domain_separator": "wildfire-combined-v3-feature-snapshot-v1\n",
        "canonicalization": (
            "Serialize the payload as UTF-8 JSON with sorted object keys, separators "
            "(comma, colon), ensure_ascii=false, and no NaN/Infinity; timestamps are "
            "UTC ISO-8601 ending in Z; component digests are lowercase 64-character "
            "SHA-256 hex. Prefix the domain separator bytes before hashing."
        ),
        "payload_fields": [
            "contract_id", "feature_contract_sha256", "issue_time_utc", "components",
        ],
        "component_hash_fields": list(COMBINED_SNAPSHOT_COMPONENT_FIELDS),
        "output_format": "lowercase 64-character SHA-256 hex",
        "keep_component_ids": [
            "source_vintage_id", "historical_weather_vintage_id",
            "fire_history_vintage_id", "gold_run_id",
        ],
        "no_source_substitution": True,
    }

    component_evidence_interface = value.get("component_evidence_interface")
    component_evidence_valid = component_evidence_interface == {
        "common_required_fields": [
            "status", "presence", "integrity", "asof", "coverage",
            "source_id", "manifest_sha256", "artifact_sha256",
            "availability_method", "available_at_utc", "attestation_sha256",
        ],
        "state_dimensions": {
            "presence": ["absent", "present"],
            "integrity": ["not_checked", "verified", "invalid"],
            "asof": ["unproven", "ineligible", "eligible"],
            "coverage": ["not_evaluated", "complete", "incomplete"],
        },
        "feature_table_gate": (
            "all component bundles must be present, integrity-verified and "
            "asof-eligible; coverage may be incomplete only for weather/FIRMS "
            "and then affected predictors become insufficient_data"
        ),
        "retrospective_policy": (
            "integrity-verified but asof-ineligible or unproven inputs remain "
            "research-only and cannot produce a prospective feature table"
        ),
        "missing_bundle_policy": (
            "absent, invalid, or unverifiable component bundles block "
            "feature-table creation; never replace missing input with zero"
        ),
        "required_status": (
            "verified only after confined-path, manifest, artifact size/hash, "
            "schema, and source-as-of checks pass"
        ),
        "verified_provider_publication_evidence": [
            "publication_time_verified=true",
        ],
        "contemporaneous_capture_evidence": [
            "clock_attestation_verified=true",
            "attestation_sha256 pins the UTC clock evidence",
        ],
        "forecast_fields": ["issue_time_utc"],
        "historical_weather_fields": [
            "coverage_start_utc", "coverage_end_exclusive_utc",
        ],
        "gold_fields": [
            "grid_version", "crs", "forest_threshold", "grid_origin_x_m",
            "grid_origin_y_m", "grid_size_m", "eligible_grid_count",
            "eligible_grid_mapping_sha256", "static_layer_release_upper_bound_utc",
            "static_layer_asof_status",
        ],
        "gold_release_time_rule": (
            "static_layer_release_upper_bound_utc must conservatively bound the "
            "latest release time of every static source used by the eligible grid; "
            "date-only release evidence maps to 00:00:00Z on the following calendar "
            "day; issue_time_utc must be no earlier than this bound"
        ),
        "gold_mapping_hash": {
            "algorithm": "sha256_canonical_json_v1",
            "payload": (
                "grid_version, forest_threshold, grid_definition "
                "{origin_x_m, origin_y_m, size_m}, and eligible_cells sorted by "
                "grid_id/ix/iy; each cell contains grid_id, weather_grid_id, ix, "
                "and iy"
            ),
            "canonicalization": (
                "UTF-8 JSON, sorted object keys, separators (comma, colon), "
                "ensure_ascii=false, allow_nan=false"
            ),
            "output": "lowercase 64-character SHA-256 hex",
        },
        "fire_history_fields": [
            "coverage_start_utc", "coverage_end_exclusive_utc",
            "snapshot_complete_for_region_and_window",
        ],
        "source_evidence_is_not_self_attestation": (
            "status=verified and integrity/asof state values must be returned by "
            "a manifest/artifact and availability-evidence verifier; "
            "caller-supplied status/booleans without verified hashes and trusted "
            "availability records are insufficient"
        ),
    }

    readiness = value.get("readiness_and_missingness")
    readiness = readiness if isinstance(readiness, dict) else {}
    completeness = readiness.get("forecast_hour_completeness")
    completeness = completeness if isinstance(completeness, dict) else {}
    required_hourly_variables = completeness.get("required_hourly_variables")
    history_denominator = readiness.get("historical_weather_coverage_denominator")
    history_denominator = history_denominator if isinstance(history_denominator, dict) else {}
    train_imputer = readiness.get("train_only_weather_imputer")
    train_imputer = train_imputer if isinstance(train_imputer, dict) else {}
    train_imputer_valid = (
        train_imputer.get("eligible_features") == [
            "observed_precipitation_sum_prev7d_mm",
            "observed_temperature_mean_prev7d_c",
            "observed_humidity_mean_prev7d_pct",
        ]
        and train_imputer.get("fit_partition") == (
            "train only after trusted source/label checks and chronological issue-time partitioning"
        )
        and train_imputer.get("minimum_complete_train_rows_per_feature") == 20
        and train_imputer.get("minimum_distinct_train_issue_times_per_feature") == 5
        and train_imputer.get("apply_partitions") == [
            "train", "calibration", "validation", "test", "scoring",
        ]
        and train_imputer.get("strategies") == {
            "observed_precipitation_sum_prev7d_mm": (
                "median of positive complete-train values; if positive support is below the minimum, leave missing"
            ),
            "observed_temperature_mean_prev7d_c": "median of complete-train values",
            "observed_humidity_mean_prev7d_pct": "median of complete-train values",
        }
        and train_imputer.get("candidate_mutability") == (
            "candidate bundles remain unchanged; write processed model matrices separately"
        )
        and train_imputer.get("labels_used_as_predictors") is False
        and {
            "feature_contract_id", "feature_contract_sha256", "fit_partition",
            "fit_row_keys_sha256", "minimum_support",
            "statistics_by_feature", "imputer_code_sha256", "artifact_sha256",
            "evaluation_policy_sha256", "cohort_binding_contract_sha256",
            "candidate_manifest_sha256_values", "candidate_artifact_sha256_values",
            "trusted_source_verifier_result_sha256_values",
            "trusted_settlement_verifier_result_sha256_values",
            "trusted_input_bindings_sha256",
            "fit_period_utc", "issue_time_partition_membership_sha256",
            "purge_result_sha256", "local_candidate_issue_inventory_sha256",
            "local_candidate_inventory_result_sha256",
            "candidate_inventory_verifier_code_sha256",
            "local_candidate_inventory_result_status",
            "complete_candidate_issue_inventory_sha256",
            "split_purge_verifier_result_sha256",
            "split_purge_result_status",
        }.issubset(set(train_imputer.get("required_artifact_pins", [])))
    )
    readiness_valid = (
        readiness.get("weather_coverage_minimum_percent") == 90
        and readiness.get("target_forecast_hour_count") == 24
        and completeness.get("valid_time_set") == (
            "exactly 24 unique contiguous UTC timestamps issue_time_utc + 0h through "
            "issue_time_utc + 23h; no gaps, duplicates, or timestamps outside "
            "[issue_time_utc, issue_time_utc + 24h)"
        )
        and isinstance(required_hourly_variables, list)
        and all(isinstance(item, str) for item in required_hourly_variables)
        and set(required_hourly_variables) == {
            "temperature_2m_c", "relative_humidity_2m_pct",
            "precipitation_mm", "wind_speed_10m_ms",
        }
        and "finite and non-null for all 24 timestamps" in str(
            completeness.get("value_rule", "")
        )
        and history_denominator.get("prev24h") == "24 expected hourly valid_time samples"
        and history_denominator.get("prev7d") == "168 expected hourly valid_time samples"
        and "distinct finite expected hourly samples" in str(
            history_denominator.get("calculation", "")
        )
        and "do not claim hourly coverage" in str(
            history_denominator.get("daily_only_sources", "")
        )
        and "do not map missing precipitation" in str(
            readiness.get("missing_core_input_behavior", "")
        )
        and {
            "availability_provenance", "weather_variable_coverage_24h",
            "weather_variable_coverage_7d",
        }.issubset(set(readiness.get("metadata_only_fields", [])))
        and readiness.get("imputation") == (
            "Only the three observed 7-day weather aggregates may be imputed after "
            "chronological split: a candidate row with 90% to less than 100% coverage "
            "for the affected variable remains immutable and insufficient_data, with "
            "its predictor null and per-variable coverage retained. After trusted "
            "source/label validation and issue-time partitioning, fit each imputer on "
            "eligible train rows only using complete train values; apply the pinned "
            "statistics unchanged to train, calibration, validation, test, or scoring "
            "rows. For 7-day precipitation, use the median of positive complete-train "
            "values; if the configured support floor or positive support is not met, "
            "leave the row insufficient. Never impute 24-hour observed weather, "
            "forecast weather, fire-history, static, or seasonality predictors; never "
            "map missing/API failure to zero. Keep candidate artifacts unchanged and "
            "write any model matrix separately with imputer lineage."
        )
        and train_imputer_valid
    )

    evaluation = value.get("evaluation")
    evaluation = evaluation if isinstance(evaluation, dict) else {}
    metrics = evaluation.get("required_metrics")
    metrics_valid = (isinstance(metrics, list)
                     and all(isinstance(item, str) for item in metrics))
    metric_names = set(metrics) if metrics_valid else set()
    expected_metrics = {
        "PR-AUC", "precision_at_validation_threshold", "recall_at_validation_threshold",
        "F1_at_validation_threshold", "confusion_matrix_at_validation_threshold",
        "Recall@5%", "mean_daily_alert_fraction", "coverage_and_support_by_month_and_season",
    }
    budget = evaluation.get("validation_alert_budget")
    budget = budget if isinstance(budget, dict) else {}
    recall_definition = evaluation.get("recall_at_5_percent_definition")
    recall_definition = recall_definition if isinstance(recall_definition, dict) else {}
    stages = evaluation.get("feature_stage_evaluation")
    stages = stages if isinstance(stages, dict) else {}
    validation_gated_extensions = stages.get("validation_gated_extensions")
    validation_gated_extensions_valid = (
        isinstance(validation_gated_extensions, list)
        and all(isinstance(item, str) for item in validation_gated_extensions)
        and set(validation_gated_extensions) == {
            "forecast weather", "forest_fraction", "elevation_center_m", "slope_estimate_deg",
        }
    )
    feature_stage_valid = (
        stages.get("core_predictors") == [
            "observed weather", "FIRMS fire history", "seasonality",
        ]
        and stages.get("same_eligible_examples_and_time_splits") is True
        and stages.get("candidate_schema_policy") == (
            "The ordered 26 predictors in this contract define one fixed feature "
            "schema. The builder must emit all 26 and the trainer/scorer must pin "
            "this exact schema hash; no subset may be trained or scored under the "
            "same contract."
        )
        and stages.get("promotion_rule") == (
            "Compare the core subset and validation-gated extension groups on "
            "identical eligible examples with criteria predeclared in the evaluation "
            "policy. Any selected subset or changed predictor set requires a new "
            "feature_contract_id, feature version, and hash before training or "
            "scoring; it cannot be promoted under this 26-predictor contract."
        )
        and stages.get("land_cover_group") == (
            "optional; evaluate only when present in the pinned source and freeze "
            "in a new feature schema"
        )
    )
    class_imbalance = evaluation.get("class_imbalance_handling")
    class_imbalance = class_imbalance if isinstance(class_imbalance, dict) else {}
    class_counts = class_imbalance.get("required_counts")
    class_counts = class_counts if isinstance(class_counts, list) else []
    synthetic = evaluation.get("synthetic_examples")
    synthetic = synthetic if isinstance(synthetic, dict) else {}
    baseline_definitions = evaluation.get("baseline_definitions")
    baseline_definitions = baseline_definitions if isinstance(baseline_definitions, dict) else {}
    monthly_baseline = baseline_definitions.get("monthly_smoothed_prevalence")
    monthly_baseline = monthly_baseline if isinstance(monthly_baseline, str) else ""
    thirty_day_support = evaluation.get("thirty_day_pr_auc_support")
    thirty_day_support = thirty_day_support if isinstance(thirty_day_support, dict) else {}
    reproducibility = value.get("reproducibility")
    reproducibility = reproducibility if isinstance(reproducibility, dict) else {}
    required_run_metadata = [
        "seed", "model_parameters_by_candidate", "feature_contract_id",
        "feature_contract_sha256", "label_contract_id", "label_contract_sha256",
        "source_component_manifest_sha256", "source_artifact_sha256",
        "split_cutoffs_utc", "split_membership_sha256", "threshold_policy_id",
        "threshold_policy_sha256", "code_commit_or_dirty_tree_sha256",
        "code_file_sha256_by_path", "python_version", "installed_distribution_versions",
        "training_row_order_sha256", "system_platform", "machine_architecture",
        "blas_openmp_runtime_versions", "worker_thread_settings",
        "model_artifact_sha256", "evaluation_report_sha256",
    ]
    reproducibility_valid = (
        reproducibility.get("required_run_metadata") == required_run_metadata
        and reproducibility.get("code_revision_rule") == (
            "Record the Git commit and dirty/clean state. For a dirty worktree, also "
            "pin a canonical diff SHA-256 and SHA-256 for every modified source "
            "file used by the run."
        )
        and reproducibility.get("dependency_rule") == (
            "Record exact installed versions for every runtime and model dependency; "
            "requirements ranges alone are insufficient."
        )
        and reproducibility.get("runtime_rule") == (
            "Record OS build, machine architecture, BLAS/OpenMP runtime versions, "
            "CPU count, and explicit worker/thread limits; claim bitwise "
            "reproducibility only when these match."
        )
        and reproducibility.get("split_rule") == (
            "Persist frozen UTC cutoffs, issue-time group membership, purge result, "
            "and a SHA-256 of canonical split membership."
        )
        and reproducibility.get("artifact_rule") == (
            "Persist SHA-256 and byte size for each source, candidate, model, "
            "calibration, threshold, and evaluation artifact."
        )
    )
    eval_valid = (
        evaluation.get("split_unit") == (
            "issue_time_utc; all cells from one issue time stay together and one "
            "feature_snapshot_id is permitted per issue time in the cohort"
        )
        and evaluation.get("ordering") == "chronological"
        and evaluation.get("partitions") == ["train", "calibration", "validation", "test"]
        and evaluation.get("purge_cross_boundary_target_windows") is True
        and evaluation.get("cohort_integrity") == {
            "one_snapshot_per_issue_time": True,
            "duplicate_grid_issue_rule": (
                "reject the cohort if grid_id plus issue_time_utc occurs more than "
                "once, even under different feature_snapshot_id; never select "
                "duplicates based on labels"
            ),
            "multiple_snapshot_rule": (
                "reject an issue_time_utc when more than one feature_snapshot_id "
                "occurs in the cohort"
            ),
        }
        and evaluation.get("primary_metric") == "average_precision"
        and metrics_valid
        and metric_names.issuperset(expected_metrics)
        and evaluation.get("required_baselines") == [
            "global_prevalence", "monthly_smoothed_prevalence",
        ]
        and "alpha" in monthly_baseline
        and "global_prevalence" in monthly_baseline
        and evaluation.get("required_model_candidates") == ["lr", "rf"]
        and evaluation.get("optional_model_candidates") == ["xgboost"]
        and evaluation.get("same_examples_and_label_definition_for_all_candidates_and_baselines") is True
        and "pin per model candidate" in str(class_imbalance.get("class_weighting", ""))
        and "only within training partition" in str(class_imbalance.get("downsampling", ""))
        and "pre_sampling_positive_negative_ratio" in class_counts
        and "preserve original class distribution" in str(
            class_imbalance.get("evaluation_prevalence", "")
        )
        and synthetic.get("allowed") is False
        and "is_synthetic=false" in str(synthetic.get("row_requirement", ""))
        and feature_stage_valid
        and validation_gated_extensions_valid
        and budget.get("maximum_mean_daily_alert_fraction") == 0.05
        and budget.get("selection_partition") == "validation only"
        and "maximize recall" in str(budget.get("selection_objective", ""))
        and "higher threshold" in str(budget.get("selection_objective", ""))
        and budget.get("is_per_issue_hard_cap") is False
        and "never retune on test" in str(budget.get("test_alert_fraction_rule", ""))
        and "research_only" in str(budget.get("no_useful_threshold_behavior", ""))
        and isinstance(evaluation.get("optional_medium_threshold_policy"), dict)
        and evaluation["optional_medium_threshold_policy"].get("enabled") is False
        and evaluation["optional_medium_threshold_policy"].get("maximum_mean_daily_alert_fraction") == 0.20
        and isinstance(recall_definition.get("zero_positive_issue"), str)
        and bool(recall_definition.get("zero_positive_issue"))
        and "ceil(0.05 * eligible_cell_count)" in str(recall_definition.get("per_issue_ranking", ""))
        and "heldout Average Precision and Recall@5%" in str(evaluation.get("baseline_comparison", ""))
        and "weekly temporal block bootstrap" in str(evaluation.get("uncertainty", ""))
        and thirty_day_support.get("minimum_positive_rows") == 20
        and thirty_day_support.get("below_minimum_status") == "insufficient_evaluation_data"
        and evaluation.get("minimum_heldout_positive_rows") == 100
        and evaluation.get("minimum_heldout_negative_rows") == 100
        and evaluation.get("minimum_heldout_distinct_issue_times") == 30
        and evaluation.get("minimum_heldout_positive_issue_times") == 10
        and evaluation.get("minimum_heldout_negative_issue_times") == 10
        and evaluation.get("minimum_positive_season_coverage") == ["wet", "dry"]
        and evaluation.get("minimum_negative_season_coverage") == ["wet", "dry"]
        and evaluation.get("minimum_positive_issue_times_per_season") == {
            "wet": 5, "dry": 5,
        }
        and evaluation.get("minimum_negative_issue_times_per_season") == {
            "wet": 5, "dry": 5,
        }
        and "exploratory_only" in str(evaluation.get("below_minimum_support_behavior", ""))
        and "maturity proof" in str(evaluation.get("label_eligibility_rule", ""))
        and "negative observation-opportunity proof" in str(evaluation.get("label_eligibility_rule", ""))
        and evaluation.get("unknown_label_policy") == "exclude; never map unknown to zero"
        and reproducibility_valid
    )

    feasibility = value.get("current_data_feasibility")
    feasibility = feasibility if isinstance(feasibility, dict) else {}
    evidence = feasibility.get("readiness_evidence")
    evidence = evidence if isinstance(evidence, dict) else {}
    required_readiness_evidence = {
        "historical_weather_source_asof_verified",
        "forecast_source_complete_and_asof_verified",
        "fire_history_snapshot_asof_verified",
        "settled_label_bundle_verified",
        "positive_observation_proof_verified",
        "negative_observation_opportunity_proof_verified",
        "minimum_class_support_met",
    }
    blocked_readiness_valid = (
        feasibility.get("status") == "blocked_for_prospective_use"
        and feasibility.get("scoring_training_allowed_from_current_inventory") is False
        and len(evidence) == len(required_readiness_evidence)
        and all(evidence.get(key) is False for key in required_readiness_evidence)
        and "not_available" in str(feasibility.get("local_settled_label_bundle_status", ""))
        and "not_verified" in str(feasibility.get("local_negative_observability_proof_status", ""))
        and "not_established" in str(feasibility.get("local_mature_label_support_status", ""))
    )
    # Readiness claims require a separate artifact-verifying gate; this static
    # design audit must never accept self-attested booleans as operational proof.
    feasibility_valid = blocked_readiness_valid

    implementation = value.get("implementation")
    implementation = implementation if isinstance(implementation, dict) else {}
    implementation_components = implementation.get("components")
    implementation_components = (
        implementation_components if isinstance(implementation_components, dict) else {}
    )
    acceptance_evidence = implementation.get("acceptance_evidence")
    # A list of prose strings cannot establish implemented/evaluated status.
    # Keep this audit design-only until a separate evidence verifier is wired.
    implemented_valid = False
    design_only_valid = (
        value.get("status") == "design_only"
        and implementation.get("status") == "not_implemented"
        and implementation_components == {
            "candidate_builder": "not_implemented",
            "training_and_evaluation_path": "not_implemented",
            "scoring_compatibility_and_output_writer": "not_implemented",
        }
        and acceptance_evidence == []
    )
    partial_feature_transform_valid = (
        value.get("status") == "design_only"
        and implementation.get("status") == "partial_design_only"
        and implementation_components == {
            "candidate_builder": (
                "in_memory_feature_transformation_only_from_caller_verified_sources"
            ),
            "training_and_evaluation_path": "not_implemented",
            "scoring_compatibility_and_output_writer": "not_implemented",
        }
        and acceptance_evidence == []
    )
    implementation_valid = (
        implemented_valid or design_only_valid or partial_feature_transform_valid
    )
    return (
        value.get("contract_id") == COMBINED_FEATURE_CONTRACT_ID
        and value.get("feature_version") == "3.0.0"
        and value.get("issue_schedule") == COMBINED_ISSUE_SCHEDULE
        and value.get("predictor_count") == len(COMBINED_PREDICTOR_COLUMNS)
        and predictor_records_valid
        and optional_predictors_valid
        and keys_valid
        and windows == expected_windows
        and availability_valid
        and local_bundle_interface_valid
        and target_valid
        and feature_derivation_valid
        and snapshot_valid
        and component_evidence_valid
        and readiness_valid
        and eval_valid
        and feasibility_valid
        and implementation_valid
    )


def audit_prediction_output_contract(
    evaluation_policy: dict[str, Any] | None,
    evaluation_policy_sha256: str | None = None,
) -> dict[str, Any]:
    """Audit the design-only score-bundle contract without touching forecast data."""
    try:
        contract, contract_sha256 = _read_contract_record(
            PREDICTION_OUTPUT_CONTRACT_PATH, PREDICTION_OUTPUT_CONTRACT_ID,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        return {
            "schema_version": 1,
            "contract_id": PREDICTION_OUTPUT_CONTRACT_ID,
            "status": "invalid",
            "sha256": None,
            "risk_threshold_policy_sha256": None,
            "blockers": ["prediction_output_contract_unreadable_or_invalid"],
            "forecast_data_reads_performed": False,
            "writes_performed": False,
        }

    try:
        threshold_policy, threshold_policy_sha256 = _read_contract_record(
            RISK_THRESHOLD_POLICY_PATH, RISK_THRESHOLD_POLICY_ID,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        threshold_policy = None
        threshold_policy_sha256 = None

    try:
        combined_feature_contract, combined_feature_sha256 = _read_contract_record(
            COMBINED_FEATURE_CONTRACT_PATH, COMBINED_FEATURE_CONTRACT_ID,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        combined_feature_contract = None
        combined_feature_sha256 = None

    contract_status = contract.get("status")
    shape_valid = (
        isinstance(contract_status, str)
        and contract_status in {"design_only", "approved"}
        and isinstance(contract.get("semantics"), dict)
        and isinstance(contract.get("run_identity"), dict)
        and _field_schema_valid(contract.get("run_record"), RUN_RECORD_FIELD_TYPES)
        and _field_schema_valid(contract.get("cell_record"), CELL_RECORD_FIELD_TYPES)
        and isinstance(contract.get("expected_cell_universe"), dict)
        and isinstance(contract.get("risk_threshold_policy"), dict)
        and isinstance(contract.get("bundle"), dict)
        and isinstance(contract.get("publication_rules"), dict)
        and isinstance(contract.get("lineage_and_monitoring"), dict)
    )
    blockers: list[str] = []
    if not shape_valid:
        blockers.append("prediction_output_contract_shape_invalid")
    if threshold_policy is None:
        blockers.append("prediction_risk_threshold_policy_unreadable_or_invalid")
    if combined_feature_contract is None:
        blockers.append("combined_feature_contract_unreadable_or_invalid")

    run = contract.get("run_record")
    run = run if isinstance(run, dict) else {}
    cell = contract.get("cell_record")
    cell = cell if isinstance(cell, dict) else {}
    bundle = contract.get("bundle")
    bundle = bundle if isinstance(bundle, dict) else {}
    publication = contract.get("publication_rules")
    publication = publication if isinstance(publication, dict) else {}
    required_artifacts = {"forecast.parquet", "forecast.geojson", "forecast.csv", "manifest.json"}
    declared_artifacts = bundle.get("canonical_artifacts")
    if (not isinstance(declared_artifacts, list)
            or not all(isinstance(item, str) for item in declared_artifacts)
            or not required_artifacts.issubset(set(declared_artifacts))):
        blockers.append("prediction_output_artifact_formats_incomplete")
    required_manifest_pins = {
        "forecast_run_id",
        "all run_record fields",
        "candidate manifest and artifact SHA-256 values",
        "model manifest and complete artifact inventory SHA-256 values",
        "feature and label contract IDs and hashes",
        "evaluation policy ID and hash",
        "scoring code version and output schema version",
        "pinned expected-cell-universe lineage and eligibility parameters",
        "risk-threshold policy ID, hash, selected values, method, and class support",
        "run_mode and historical replay qualification",
        "source freshness, coverage, and host-clock/as-of qualifications",
        "row counts and each artifact path, byte count, and SHA-256",
    }
    if not _contains_required_texts(bundle.get("manifest_must_pin"), required_manifest_pins):
        blockers.append("prediction_manifest_lineage_pins_incomplete")
    if (run.get("completed_count_invariant")
            != "expected_cell_count = scored_cell_count + insufficient_cell_count"):
        blockers.append("prediction_run_count_invariant_missing")
    if (not isinstance(cell.get("state_invariants"), dict)
            or not isinstance(bundle.get("cross_format_rule"), str)
            or "same cell keys" not in bundle.get("cross_format_rule", "")):
        blockers.append("prediction_cell_or_cross_format_invariants_missing")
    expected_cell_invariants = {
        "scored": "risk_score and risk_level are non-null; reason_code is null",
        "insufficient_data": (
            "risk_score and risk_level are null; reason_code is non-empty; "
            "never substitute zero or low risk"
        ),
        "unknown_labels": "remain pending and are never mapped to negative labels",
    }
    if cell.get("state_invariants") != expected_cell_invariants:
        blockers.append("prediction_cell_state_semantics_invalid")
    field_mappings = contract.get("field_mappings")
    if (not isinstance(field_mappings, dict)
            or field_mappings.get("srs_issue_time") != "issue_time_utc"
            or field_mappings.get("srs_valid_end") != "valid_end_utc"
            or field_mappings.get("stored_probability") != "risk_score in [0,1]"
            or field_mappings.get("dashboard_probability_percent") != "risk_score multiplied by 100"
            or "separately versioned route" not in str(
                field_mappings.get("retrospective_api_compatibility", "")
            )):
        blockers.append("prediction_field_mappings_invalid")
    required_publish_checks = {
        "verify all staged artifact sizes and SHA-256 values",
        "verify unique cell keys and exact equality to the pinned expected eligible-cell universe",
        "verify scored/insufficient state invariants and count invariant",
        "verify all lineage pins against the preflight-approved inputs",
        "check run_mode, deployment_scope, and source_asof_status against source_asof_run_qualification",
    }
    if (not isinstance(publication.get("validation_before_publish"), list)
            or not all(isinstance(item, str)
                       for item in publication.get("validation_before_publish", []))
            or not required_publish_checks.issubset(
                set(publication.get("validation_before_publish", []))
            )
            or "unique staging directory" not in str(publication.get("staging", ""))
            or "atomically rename" not in str(publication.get("commit_boundary", ""))
            or "previously absent" not in str(publication.get("commit_boundary", ""))
            or "never expose" not in str(publication.get("failed_run_behavior", ""))
            or "preserve every prior" not in str(publication.get("failed_run_behavior", ""))
            or "fully verified" not in str(publication.get("serving_behavior", ""))
            or "cannot be represented as a current forecast" not in str(
                publication.get("research_scope_rule", "")
            )
            or "or served" not in str(publication.get("research_scope_rule", ""))
            or "do not create or move" not in str(publication.get("latest_pointer", ""))):
        blockers.append("prediction_publication_rules_incomplete")

    semantics = contract.get("semantics")
    semantics = semantics if isinstance(semantics, dict) else {}
    if semantics.get("feature_semantics_status") != "resolved":
        blockers.append("prediction_feature_semantics_unresolved")
    if semantics.get("feature_contract_id") != COMBINED_FEATURE_CONTRACT_ID:
        blockers.append("prediction_output_feature_contract_id_mismatch")
    if semantics.get("feature_contract_sha256") != COMBINED_FEATURE_CONTRACT_SHA256:
        blockers.append("prediction_output_feature_contract_sha256_mismatch")
    combined_implementation = (
        combined_feature_contract.get("implementation")
        if isinstance(combined_feature_contract, dict) else None
    )
    combined_implementation = (
        combined_implementation if isinstance(combined_implementation, dict) else {}
    )
    expected_implementation_status = (
        "implemented_and_evaluated"
        if combined_implementation.get("status") == "implemented_and_evaluated"
        else "pending"
    )
    if semantics.get("feature_contract_implementation_status") != expected_implementation_status:
        blockers.append("prediction_feature_contract_implementation_evidence_missing")
    combined_data_feasibility = (
        combined_feature_contract.get("current_data_feasibility")
        if isinstance(combined_feature_contract, dict) else None
    )
    combined_evaluation = (
        combined_feature_contract.get("evaluation")
        if isinstance(combined_feature_contract, dict) else None
    )
    combined_shape_valid = (
        _combined_feature_design_shape_valid(combined_feature_contract)
        and isinstance(combined_feature_sha256, str)
        and len(COMBINED_FEATURE_CONTRACT_SHA256) == 64
        and combined_feature_sha256 == COMBINED_FEATURE_CONTRACT_SHA256
    )
    if not combined_shape_valid:
        blockers.append("combined_feature_contract_shape_invalid")
    if (not isinstance(combined_feature_contract, dict)
            or combined_feature_contract.get("status") != "approved"):
        blockers.append("combined_feature_contract_not_implemented_or_approved")
    if (not isinstance(combined_data_feasibility, dict)
            or combined_data_feasibility.get("status") != "ready_for_prospective_use"
            or combined_data_feasibility.get("scoring_training_allowed_from_current_inventory") is not True):
        blockers.append("combined_feature_sources_not_asof_ready")
    expected_asof_values = {
        "collector_receipt_before_issue_provider_publication_unverified_host_clock_unattested",
        "provider_publication_time_verified",
        "contemporaneous_capture_with_attested_utc_clock",
        "retrospective_assumed",
    }
    source_asof_values = semantics.get("source_asof_status_values")
    asof_qualification = semantics.get("source_asof_run_qualification")
    asof_qualification = asof_qualification if isinstance(asof_qualification, dict) else {}
    trusted_operational_asof = [
        "provider_publication_time_verified",
        "contemporaneous_capture_with_attested_utc_clock",
    ]
    if (not isinstance(source_asof_values, list)
            or not all(isinstance(item, str) for item in source_asof_values)
            or set(source_asof_values) != expected_asof_values
            or "retrospective_assumed unless" not in str(semantics.get("historical_replay_asof_rule", ""))
            or asof_qualification.get("prospective_forecast_allowed_statuses") != trusted_operational_asof
            or asof_qualification.get("operational_approved_allowed_statuses") != trusted_operational_asof
            or asof_qualification.get("prospective_forecast_allowed_deployment_scopes") != [
                "research_only", "operational_approved",
            ]
            or asof_qualification.get("historical_replay_allowed_deployment_scopes") != [
                "research_only",
            ]
            or asof_qualification.get("historical_replay_allowed_statuses") != [
                "provider_publication_time_verified",
                "contemporaneous_capture_with_attested_utc_clock",
                "retrospective_assumed",
                "collector_receipt_before_issue_provider_publication_unverified_host_clock_unattested",
            ]
            or asof_qualification.get("unverified_receipt_scope") != (
                "historical_replay with research_only deployment only; never served or described as a current forecast"
            )
            or asof_qualification.get("serving_rule") != (
                "serving_status=served requires prospective_forecast and operational_approved; "
                "historical_replay or research_only must remain not_served"
            )
            or semantics.get("run_mode_values") != ["prospective_forecast", "historical_replay"]):
        blockers.append("prediction_asof_or_replay_semantics_invalid")

    revision = run.get("revision_rule")
    revision = revision if isinstance(revision, dict) else {}
    if revision.get("catalog_implementation_status") != "implemented":
        blockers.append("prediction_revision_catalog_not_implemented")
    if (run.get("run_status_values") != ["blocked", "running", "failed", "published"]
            or run.get("deployment_scope_values") != ["research_only", "operational_approved"]
            or run.get("serving_status_values") != ["not_served", "served"]):
        blockers.append("prediction_lifecycle_scopes_not_separated")

    thresholds = contract.get("risk_threshold_policy")
    thresholds = thresholds if isinstance(thresholds, dict) else {}
    threshold_values_valid = False
    threshold_policy_acceptance = (
        threshold_policy.get("acceptance")
        if isinstance(threshold_policy, dict) else None
    )
    medium = threshold_policy.get("medium_threshold") if isinstance(threshold_policy, dict) else None
    high = threshold_policy.get("high_threshold") if isinstance(threshold_policy, dict) else None
    if isinstance(threshold_policy, dict):
        threshold_rules = threshold_policy.get("rules")
        threshold_rules = threshold_rules if isinstance(threshold_rules, dict) else {}
        threshold_values_valid = (
            threshold_policy.get("policy_status") == "active"
            and isinstance(evaluation_policy, dict)
            and evaluation_policy.get("policy_status") == "active"
            and threshold_policy.get("evaluation_policy_id") == evaluation_policy.get("policy_id")
            and isinstance(evaluation_policy_sha256, str)
            and threshold_policy.get("evaluation_policy_sha256") == evaluation_policy_sha256
            and isinstance(threshold_policy.get("evaluation_generation_id"), str)
            and bool(threshold_policy.get("evaluation_generation_id"))
            and isinstance(threshold_policy.get("selection_method"), str)
            and bool(threshold_policy.get("selection_method"))
            and isinstance(medium, (int, float)) and not isinstance(medium, bool)
            and isinstance(high, (int, float)) and not isinstance(high, bool)
            and math.isfinite(float(medium)) and math.isfinite(float(high))
            and 0 <= medium <= high <= 1
            and isinstance(threshold_policy.get("boundary_rule"), str)
            and bool(threshold_policy.get("boundary_rule"))
            and isinstance(threshold_policy.get("support_summary"), dict)
            and bool(threshold_policy.get("support_summary"))
            and isinstance(threshold_policy_acceptance, dict)
            and threshold_policy_acceptance.get("status") == "validated"
            and threshold_policy_acceptance.get("thresholds_validation_selected") is True
            and threshold_policy_acceptance.get("heldout_comparison_complete") is True
            and threshold_policy_acceptance.get("operational_use_allowed") is True
            and threshold_rules.get("threshold_order") == "0 <= medium_threshold <= high_threshold <= 1"
            and threshold_rules.get("threshold_selection_partition")
            == "validation only; never tune on heldout test"
            and threshold_rules.get("no_fabricated_cutoffs") is True
        )
    required_threshold_fields = thresholds.get("required_policy_fields")
    threshold_mapping_valid = (
        thresholds.get("source_contract_id") == RISK_THRESHOLD_POLICY_ID
        and thresholds.get("source_path") == "contracts/wildfire_risk_threshold_policy_v1.json"
        and thresholds.get("must_match_evaluation_policy_id_and_sha256") is True
        and isinstance(required_threshold_fields, list)
        and all(isinstance(item, str) for item in required_threshold_fields)
        and set(required_threshold_fields) == {
            "evaluation_generation_id", "selection_method", "high_threshold",
            "medium_threshold", "boundary_rule", "support_summary",
        }
        and thresholds.get("current_implementation_status") in {
            "not_implemented", "implemented",
        }
    )
    if not threshold_mapping_valid:
        blockers.append("prediction_risk_threshold_contract_mapping_invalid")
    if (thresholds.get("current_implementation_status") != "implemented"
            or not threshold_values_valid):
        blockers.append("prediction_risk_thresholds_unconfigured_or_unvalidated")

    universe = contract.get("expected_cell_universe")
    universe = universe if isinstance(universe, dict) else {}
    expected_universe_lineage = {
        "gold_run_id", "gold_manifest_sha256", "gold_grid_sha256", "grid_version",
        "forest_threshold", "geometry_crs",
    }
    if (not isinstance(universe.get("required_lineage"), list)
            or not all(isinstance(item, str) for item in universe.get("required_lineage", []))
            or not expected_universe_lineage.issubset(set(universe.get("required_lineage", [])))
            or universe.get("expected_cell_count_minimum") != 1
            or universe.get("reconciliation") != (
                "published rows must contain every expected eligible grid_id exactly once "
                "and no other grid_id"
            )
            or universe.get("missing_input_behavior") != (
                "emit one insufficient_data row with a reason_code for each expected cell "
                "whose required inputs are missing or not ready"
            )
            or universe.get("global_integrity_failure_behavior") != (
                "schema or source-integrity failure blocks publication of the entire run"
            )):
        blockers.append("prediction_expected_cell_universe_invalid")

    lineage = contract.get("lineage_and_monitoring")
    lineage = lineage if isinstance(lineage, dict) else {}
    required_lineage_pins = {
        "candidate manifest and all candidate artifact hashes",
        "source archive, weather response, Gold manifest, Gold grid and geometry hashes",
        "feature and label contract IDs and hashes",
        "model manifest and complete model/preprocessing/calibration artifact hashes",
        "evaluation policy and threshold hashes",
        "scoring code content hash and configuration hash",
        "host-clock and source-as-of qualification",
    }
    required_monitor_fields = {
        "source lag and receipt times",
        "ready, insufficient, quarantined and expected cell counts",
        "run duration, failed stage and error code",
        "freshness state",
    }
    degraded_rules = lineage.get("degraded_rules")
    failed_rules = lineage.get("failed_rules")
    if (not _contains_required_texts(lineage.get("required_pins"), required_lineage_pins)
            or not _contains_required_texts(
                lineage.get("required_monitor_summary"), required_monitor_fields
            )
            or not isinstance(degraded_rules, list)
            or not all(isinstance(item, str) for item in degraded_rules)
            or set(degraded_rules) != {"source_lag_hours > 24", "missing_cell_ratio > 0.10"}
            or not isinstance(failed_rules, list)
            or not all(isinstance(item, str) for item in failed_rules)
            or set(failed_rules) != {"schema_error", "publish_error"}
            or "retain the previous published run" not in str(
                lineage.get("late_publish_rule", "")
            )):
        blockers.append("prediction_lineage_or_monitor_contract_incomplete")

    run_identity = contract.get("run_identity")
    run_identity = run_identity if isinstance(run_identity, dict) else {}
    if (run_identity.get("same_identity_same_content") != "idempotent_no_op"
            or run_identity.get("same_identity_different_content") != "conflict_fail_closed"
            or run_identity.get("overwrite_existing_run") is not False
            or not isinstance(run_identity.get("canonicalization"), str)
            or "sha256" not in str(run_identity.get("derivation", "")).lower()):
        blockers.append("prediction_run_identity_rules_invalid")

    deployment = evaluation_policy.get("training") if isinstance(evaluation_policy, dict) else None
    if (not isinstance(evaluation_policy, dict)
            or evaluation_policy.get("policy_status") != "active"
            or not isinstance(deployment, dict)
            or deployment.get("operational_use_allowed") is not True):
        blockers.append("prediction_operational_policy_not_approved")

    acceptance = contract.get("acceptance")
    acceptance = acceptance if isinstance(acceptance, dict) else {}
    if (contract_status == "design_only"
            or acceptance.get("current_state") != "implemented_and_evaluated"
            or acceptance.get("this_contract_creates_scores") is not False
            or acceptance.get("this_contract_authorizes_serving") is not False):
        blockers.append("prediction_output_contract_design_only")
    if acceptance.get("scoring_runtime_status") != "implemented_and_evaluated":
        blockers.append("prediction_scoring_runtime_not_implemented")
    if acceptance.get("bundle_writer_status") != "implemented_and_evaluated":
        blockers.append("prediction_bundle_writer_not_implemented")
    if acceptance.get("serving_route_status") != "implemented_and_evaluated":
        blockers.append("prediction_serving_route_not_implemented")
    return {
        "schema_version": 1,
        "contract_id": PREDICTION_OUTPUT_CONTRACT_ID,
        "status": "blocked" if blockers else "ready",
        "contract_status": contract.get("status"),
        "sha256": contract_sha256,
        "required_feature_contract_id": COMBINED_FEATURE_CONTRACT_ID,
        "required_feature_contract_sha256": combined_feature_sha256,
        "risk_threshold_policy_sha256": threshold_policy_sha256,
        "blockers": list(dict.fromkeys(blockers)),
        "forecast_data_reads_performed": False,
        "writes_performed": False,
        "authorization_scope": "prospective_operational_forecast",
    }
