"""Immutable local bundles for unlabeled combined-v2 wildfire candidates.

This module is deliberately separate from the v1 candidate/training path. It
contains no provider client and never attaches labels, trains a model, scores
rows, or publishes forecast output. A caller-supplied verifier is outside its
network-activity boundary and must be kept local by the caller.
"""
from __future__ import annotations

import hashlib
import ctypes
import errno
import json
import os
import re
import stat
import sys
import uuid
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

import wildfire_combined_v2_assembler as assembler
import wildfire_combined_v2_features as feature_builder
import wildfire_prospective_contracts as contracts


ROOT = Path(__file__).resolve().parent
CANDIDATE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_candidates_v3"
SCHEMA_ID = "wildfire_combined_v3_feature_candidate_v1"
ARTIFACT_NAME = "features.parquet"
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_ARTIFACT_BYTES = 2 * 1024 * 1024 * 1024
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
CANDIDATE_ID_RE = re.compile(r"candidate_v3_[0-9a-f]{64}\Z")
PREDICTORS = tuple(contracts.COMBINED_PREDICTOR_COLUMNS)
REQUIRED_METADATA_COLUMNS = {
    "grid_id",
    "issue_time_utc",
    "feature_snapshot_id",
    "source_vintage_id",
    "historical_weather_vintage_id",
    "fire_history_vintage_id",
    "gold_run_id",
    "target_start_utc",
    "target_end_exclusive_utc",
    "weather_coverage_24h",
    "weather_coverage_7d",
    "weather_variable_coverage_24h",
    "weather_variable_coverage_7d",
    "availability_provenance",
    "availability_method",
    "source_asof_status",
    "is_synthetic",
    "candidate_status",
    "missing_features",
    "data_status",
    "reason_code",
    "fire_source_status",
}
FORBIDDEN_LABEL_COLUMNS = {
    "label_detection_any",
    "label_status",
    "label_available_at_utc",
    "label_vintage_id",
}
LINEAGE_COMPONENTS = ("gold", "forecast", "historical_weather", "fire_history")
ROW_PROVENANCE_COMPONENTS = {
    "gold": "gold",
    "forecast": "forecast_weather",
    "historical_weather": "historical_weather",
    "fire_history": "fire_history",
}
LINEAGE_CLAIMS_ONLY = (
    "manifest pins only; source manifests and provider/clock evidence are not re-read"
)
MANIFEST_FIELDS = {
    "schema_version", "candidate_schema_id", "bundle_kind", "candidate_id", "status",
    "feature_contract_id", "feature_contract_version", "feature_contract_sha256",
    "label_contract_id", "label_contract_sha256", "issue_time_utc", "target_window",
    "feature_snapshot_id", "predictor_columns", "columns", "metadata_columns",
    "component_lineage", "gold_grid_metadata", "artifact", "artifacts", "row_count",
    "data_status_counts", "training_ready", "labels_attached", "label_columns_present",
    "execution_boundary", "source_evidence_reverified_on_read",
    "lineage_claim_semantics", "manifest_authentication",
}
ARTIFACT_FIELDS = {"path", "format", "sha256", "bytes", "row_count", "pandas_dtypes"}
GOLD_METADATA_FIELDS = {
    "grid_version", "crs", "forest_threshold", "eligible_grid_count",
    "eligible_grid_mapping_sha256", "static_layer_release_upper_bound_utc",
}
LINEAGE_FIELDS = {
    "source_id", "manifest_sha256", "artifact_sha256", "presence", "integrity",
    "asof", "coverage", "availability_method", "component_available_at_utc",
    "attestation_sha256", "fire_snapshot_complete",
}
EXPECTED_FRAME_COLUMNS = tuple(feature_builder.OUTPUT_COLUMNS)


class CandidateBundleError(ValueError):
    """Stable error from combined-v2 candidate bundle validation/publication."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _is_reparse(info: os.stat_result) -> bool:
    return (
        stat.S_ISLNK(info.st_mode)
        or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
    )


def _confined_existing(path: Path, field: str) -> Path:
    root = ROOT.resolve(strict=True)
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise CandidateBundleError(f"{field}_outside_project") from error
    current = root
    for part in relative.parts:
        current = current / part
        try:
            info = current.lstat()
        except OSError as error:
            raise CandidateBundleError(f"{field}_missing_or_unreadable") from error
        if _is_reparse(info):
            raise CandidateBundleError(f"{field}_reparse_point_forbidden")
        current = current.resolve(strict=True)
        if not current.is_relative_to(root):
            raise CandidateBundleError(f"{field}_outside_project")
    return current


def _ensure_directory(path: Path, field: str) -> Path:
    """Create a project-local directory chain while rejecting reparse points."""
    root = ROOT.resolve(strict=True)
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise CandidateBundleError(f"{field}_outside_project") from error
    current = root
    for part in relative.parts:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            try:
                current.mkdir()
            except FileExistsError:
                pass
            info = current.lstat()
        if _is_reparse(info) or not stat.S_ISDIR(info.st_mode):
            raise CandidateBundleError(f"{field}_directory_invalid")
        current = current.resolve(strict=True)
        if not current.is_relative_to(root):
            raise CandidateBundleError(f"{field}_outside_project")
    return current


def _sha256_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            size += len(chunk)
            digest.update(chunk)
    return digest.hexdigest(), size


def _atomic_rename_directory_noreplace(source: Path, destination: Path) -> None:
    """Atomically publish a populated directory without replacing an existing one."""
    if os.name == "nt":
        # Windows MoveFile semantics used by os.rename fail when destination exists.
        try:
            os.rename(source, destination)
        except FileExistsError as error:
            raise CandidateBundleError(
                "candidate_bundle_already_exists_no_overwrite"
            ) from error
        return
    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is None:
            raise CandidateBundleError("atomic_noreplace_directory_publish_unsupported")
        renameat2.argtypes = (
            ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
        )
        renameat2.restype = ctypes.c_int
        result = renameat2(
            -100, os.fsencode(source), -100, os.fsencode(destination), 1,
        )
        if result == 0:
            return
        error_number = ctypes.get_errno()
        if error_number == errno.EEXIST:
            raise CandidateBundleError("candidate_bundle_already_exists_no_overwrite")
        raise OSError(error_number, os.strerror(error_number), str(destination))
    raise CandidateBundleError("atomic_noreplace_directory_publish_unsupported")


def _sha256_stream(stream: Any, *, max_bytes: int = MAX_ARTIFACT_BYTES) -> str:
    digest = hashlib.sha256()
    byte_count = 0
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        byte_count += len(chunk)
        if byte_count > max_bytes:
            raise CandidateBundleError("candidate_artifact_size_invalid")
        digest.update(chunk)
    return digest.hexdigest()


def _read_verified_parquet(path: Path, expected_hash: str) -> pd.DataFrame:
    """Hash and parse the same open file, then confirm its bytes did not move."""
    with path.open("rb") as stream:
        before = _sha256_stream(stream)
        if before != expected_hash:
            raise CandidateBundleError("candidate_artifact_hash_mismatch")
        stream.seek(0)
        frame = pd.read_parquet(stream, engine="pyarrow")
        stream.seek(0)
        after = _sha256_stream(stream)
    if before != after:
        raise CandidateBundleError("candidate_artifact_changed_while_reading")
    return frame


def _canonical_issue_time(value: Any) -> str:
    try:
        return contracts.canonical_combined_issue_time(value)
    except ValueError as error:
        raise CandidateBundleError(str(error)) from error


def _available_time_not_after(value: Any, issue_time: str) -> bool:
    if value is None:
        return True
    try:
        timestamp = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError):
        return False
    if timestamp.tzinfo is None:
        return False
    return timestamp.tz_convert("UTC") <= pd.Timestamp(issue_time)


def _lineage_pins(lineage: Any) -> dict[str, str]:
    if not isinstance(lineage, dict) or set(lineage) != set(LINEAGE_COMPONENTS):
        raise CandidateBundleError("candidate_component_lineage_invalid")
    mapping = {
        "forecast": (
            "source_vintage_id", "source_manifest_sha256", "forecast_artifact_sha256",
        ),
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
    pins: dict[str, str] = {}
    for component, fields in mapping.items():
        state = lineage.get(component)
        if not isinstance(state, dict) or set(state) != LINEAGE_FIELDS:
            raise CandidateBundleError("candidate_component_lineage_invalid")
        for field, source_field in zip(fields, ("source_id", "manifest_sha256", "artifact_sha256")):
            value = state.get(source_field)
            if not isinstance(value, str) or not value:
                raise CandidateBundleError("candidate_component_lineage_pin_missing")
            pins[field] = value
        if state.get("presence") != "present" or state.get("integrity") != "verified":
            raise CandidateBundleError("candidate_component_not_verified")
        if state.get("asof") != "eligible":
            raise CandidateBundleError("candidate_component_not_asof_eligible")
        if state.get("coverage") not in {"complete", "incomplete"}:
            raise CandidateBundleError("candidate_component_coverage_invalid")
        if state.get("availability_method") not in feature_builder.ALLOWED_AVAILABILITY_METHODS:
            raise CandidateBundleError("candidate_component_availability_method_invalid")
        component_available = state.get("component_available_at_utc")
        if _canonical_issue_time(component_available) != component_available:
            raise CandidateBundleError("candidate_component_available_time_invalid")
        attestation = state.get("attestation_sha256")
        if (
            not isinstance(attestation, str)
            or not re.fullmatch(r"[0-9a-f]{64}", attestation)
        ):
            raise CandidateBundleError("candidate_component_attestation_hash_invalid")
        if component == "fire_history":
            if type(state.get("fire_snapshot_complete")) is not bool:
                raise CandidateBundleError("candidate_fire_completeness_claim_invalid")
        elif state.get("fire_snapshot_complete") is not None:
            raise CandidateBundleError("candidate_nonfire_completeness_claim_invalid")
    return pins


def _validate_local_contracts() -> None:
    if contracts._sha256(contracts.COMBINED_FEATURE_CONTRACT_PATH) != (
        contracts.COMBINED_FEATURE_CONTRACT_SHA256
    ):
        raise CandidateBundleError("combined_v2_feature_contract_hash_mismatch")
    if contracts._sha256(contracts.LABEL_CONTRACT_PATH) != contracts.LABEL_CONTRACT_SHA256:
        raise CandidateBundleError("combined_v2_label_contract_hash_mismatch")


def _result_without_unverified_activity_claims(summary: dict[str, Any]) -> dict[str, Any]:
    result = dict(summary)
    result.pop("provider_requests_performed", None)
    execution = result.get("execution")
    if isinstance(execution, dict):
        execution = dict(execution)
        execution.pop("provider_requests_performed", None)
        execution.pop("network_requests_performed", None)
        result["execution"] = execution
    result["candidate_writer_provider_client_used"] = False
    result["trusted_verifier_activity"] = "caller_supplied_not_observed"
    return result


def _validate_frame(frame: Any, summary: dict[str, Any]) -> tuple[str, list[str]]:
    _validate_local_contracts()
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise CandidateBundleError("candidate_frame_missing_or_empty")
    if summary.get("status") != "feature_table_built_in_memory":
        raise CandidateBundleError("candidate_summary_status_invalid")
    if summary.get("feature_contract_id") != contracts.COMBINED_FEATURE_CONTRACT_ID:
        raise CandidateBundleError("candidate_feature_contract_id_mismatch")
    if summary.get("feature_contract_sha256") != contracts.COMBINED_FEATURE_CONTRACT_SHA256:
        raise CandidateBundleError("candidate_feature_contract_hash_mismatch")
    if summary.get("label_contract_id") != contracts.LABEL_CONTRACT_ID:
        raise CandidateBundleError("candidate_label_contract_id_mismatch")
    if summary.get("label_contract_sha256") != contracts.LABEL_CONTRACT_SHA256:
        raise CandidateBundleError("candidate_label_contract_hash_mismatch")
    if summary.get("predictor_columns") != list(PREDICTORS):
        raise CandidateBundleError("candidate_predictor_order_mismatch")
    if summary.get("training_ready") is not False or summary.get("labels_attached") is not False:
        raise CandidateBundleError("candidate_must_remain_unlabeled_and_not_training_ready")
    if summary.get("writes_performed") is not False:
        raise CandidateBundleError("candidate_assembler_write_claim_invalid")

    issue_time = _canonical_issue_time(summary.get("issue_time_utc"))
    if issue_time != summary.get("issue_time_utc"):
        raise CandidateBundleError("candidate_issue_time_not_canonical_utc")
    lineage = summary.get("component_lineage")
    pins = _lineage_pins(lineage)
    if lineage["gold"].get("coverage") != "complete":
        raise CandidateBundleError("candidate_gold_coverage_not_complete")
    fire_complete = lineage["fire_history"].get("fire_snapshot_complete")
    if (
        type(fire_complete) is not bool
        or fire_complete != (lineage["fire_history"].get("coverage") == "complete")
    ):
        raise CandidateBundleError("candidate_fire_completeness_claim_invalid")
    try:
        snapshot_id = contracts.combined_feature_snapshot_id(issue_time, pins)
    except (TypeError, ValueError) as error:
        raise CandidateBundleError("candidate_snapshot_pins_invalid") from error
    if snapshot_id != summary.get("feature_snapshot_id"):
        raise CandidateBundleError("candidate_snapshot_id_mismatch")

    columns = list(frame.columns)
    if not all(isinstance(column, str) for column in columns):
        raise CandidateBundleError("candidate_column_names_invalid")
    if len(columns) != len(set(columns)):
        raise CandidateBundleError("candidate_column_names_not_unique")
    if columns != list(EXPECTED_FRAME_COLUMNS):
        raise CandidateBundleError("candidate_frame_schema_or_order_mismatch")
    if not REQUIRED_METADATA_COLUMNS.issubset(columns):
        raise CandidateBundleError("candidate_required_metadata_missing")
    if not set(PREDICTORS).issubset(columns):
        raise CandidateBundleError("candidate_predictors_missing")
    if set(columns) & FORBIDDEN_LABEL_COLUMNS or any(
        column.startswith(("label_", "outcome_")) for column in columns
    ):
        raise CandidateBundleError("candidate_label_columns_forbidden")
    for column in PREDICTORS:
        if str(frame[column].dtype) != "float32":
            raise CandidateBundleError(f"candidate_predictor_dtype_invalid_{column}")

    if frame["grid_id"].isna().any() or frame["grid_id"].astype(str).duplicated().any():
        raise CandidateBundleError("candidate_grid_identity_invalid")
    if not frame["issue_time_utc"].map(_canonical_issue_time).eq(issue_time).all():
        raise CandidateBundleError("candidate_row_issue_time_mismatch")
    if not frame["feature_snapshot_id"].eq(snapshot_id).all():
        raise CandidateBundleError("candidate_row_snapshot_id_mismatch")
    expected_end = pd.Timestamp(issue_time) + pd.Timedelta(hours=24)
    for column, expected in (
        ("target_start_utc", pd.Timestamp(issue_time)),
        ("target_end_exclusive_utc", expected_end),
    ):
        try:
            values = pd.to_datetime(frame[column], utc=True, errors="raise")
        except (TypeError, ValueError, OverflowError) as error:
            raise CandidateBundleError("candidate_target_window_invalid") from error
        if not values.eq(expected).all():
            raise CandidateBundleError("candidate_target_window_mismatch")

    row_id_columns = {
        "source_vintage_id": "forecast",
        "historical_weather_vintage_id": "historical_weather",
        "fire_history_vintage_id": "fire_history",
        "gold_run_id": "gold",
    }
    for row_column, component in row_id_columns.items():
        expected_id = lineage[component]["source_id"]
        if not frame[row_column].eq(expected_id).all():
            raise CandidateBundleError("candidate_row_lineage_id_mismatch")
    if not frame["candidate_status"].eq("prospective_unlabeled_candidate").all():
        raise CandidateBundleError("candidate_row_status_invalid")
    if not frame["source_asof_status"].eq("verified").all():
        raise CandidateBundleError("candidate_row_asof_status_invalid")
    if not frame["is_synthetic"].map(
        lambda value: isinstance(value, (bool, np.bool_)) and not bool(value)
    ).all():
        raise CandidateBundleError("candidate_synthetic_rows_forbidden")
    expected_fire_status = "verified_complete" if fire_complete else "verified_incomplete"
    if not frame["fire_source_status"].eq(expected_fire_status).all():
        raise CandidateBundleError("candidate_fire_source_status_mismatch")
    for coverage_column in ("weather_coverage_24h", "weather_coverage_7d"):
        try:
            coverage = pd.to_numeric(frame[coverage_column], errors="raise").to_numpy(
                dtype="float64", na_value=np.nan,
            )
        except (TypeError, ValueError, OverflowError) as error:
            raise CandidateBundleError("candidate_weather_coverage_invalid") from error
        if not np.isfinite(coverage).all() or (coverage < 0).any() or (coverage > 100).any():
            raise CandidateBundleError("candidate_weather_coverage_out_of_range")
    coverage_fields = {
        "weather_variable_coverage_24h", "weather_variable_coverage_7d",
    }
    source_variables_by_field = {
        "weather_variable_coverage_24h": {
            "temperature_2m_c", "relative_humidity_2m_pct",
            "precipitation_mm", "wind_speed_10m_ms",
        },
        "weather_variable_coverage_7d": {
            "temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm",
        },
    }
    for row in frame.itertuples(index=False):
        numeric_coverage: dict[str, dict[str, float]] = {}
        for field in coverage_fields:
            values = getattr(row, field)
            if not isinstance(values, dict) or set(values) != source_variables_by_field[field]:
                raise CandidateBundleError("candidate_weather_variable_coverage_invalid")
            try:
                numeric = {key: float(value) for key, value in values.items()}
            except (TypeError, ValueError, OverflowError) as error:
                raise CandidateBundleError("candidate_weather_variable_coverage_invalid") from error
            if any(not np.isfinite(value) or value < 0 or value > 100 for value in numeric.values()):
                raise CandidateBundleError("candidate_weather_variable_coverage_out_of_range")
            numeric_coverage[field] = numeric
        if not np.isclose(
            float(row.weather_coverage_24h), min(numeric_coverage["weather_variable_coverage_24h"].values())
        ) or not np.isclose(
            float(row.weather_coverage_7d), min(numeric_coverage["weather_variable_coverage_7d"].values())
        ):
            raise CandidateBundleError("candidate_weather_coverage_summary_mismatch")

    predictor_values = frame.loc[:, list(PREDICTORS)].to_numpy(
        dtype="float64", na_value=np.nan,
    )
    missing_by_predictor = ~np.isfinite(predictor_values)
    ready_count = 0
    insufficient_count = 0
    for index, row in enumerate(frame.itertuples(index=False)):
        data_status = getattr(row, "data_status")
        missing_features = getattr(row, "missing_features")
        if not isinstance(missing_features, (list, tuple)):
            raise CandidateBundleError("candidate_missing_features_invalid")
        missing_set = set(missing_features)
        if not missing_set.issubset(PREDICTORS):
            raise CandidateBundleError("candidate_missing_feature_name_invalid")
        actual_missing = {
            name for name, is_missing in zip(PREDICTORS, missing_by_predictor[index])
            if bool(is_missing)
        }
        if actual_missing != missing_set:
            raise CandidateBundleError("candidate_missing_feature_values_mismatch")
        if data_status == "ready":
            if missing_set:
                raise CandidateBundleError("candidate_ready_row_has_missing_predictor")
            if getattr(row, "reason_code") is not None:
                raise CandidateBundleError("candidate_ready_row_reason_code_invalid")
            ready_count += 1
        elif data_status == "insufficient_data":
            if not missing_set:
                raise CandidateBundleError("candidate_insufficient_row_has_no_missing_predictor")
            reason_code = getattr(row, "reason_code")
            if reason_code not in {
                "v3_fire_history_snapshot_incomplete",
                "v3_required_features_missing_or_below_coverage",
                "v3_weather_7d_gap_train_imputable",
            }:
                raise CandidateBundleError("candidate_insufficient_row_reason_code_invalid")
            fire_predictors = {
                "detection_count_1d", "detection_count_7d",
                "neighbor_detection_count_7d",
            }
            has_fire_missing = bool(fire_predictors & missing_set)
            if has_fire_missing != (
                reason_code == "v3_fire_history_snapshot_incomplete"
            ):
                raise CandidateBundleError("candidate_insufficient_reason_code_mismatch")
            if reason_code == "v3_weather_7d_gap_train_imputable":
                imputable = set(feature_builder.OBSERVED_7D_IMPUTABLE_FEATURES)
                weather_coverage = getattr(row, "weather_variable_coverage_7d")
                if (
                    not missing_set
                    or not missing_set.issubset(imputable)
                    or getattr(row, "fire_source_status") != "verified_complete"
                    or getattr(row, "source_asof_status") != "verified"
                    or bool(getattr(row, "is_synthetic"))
                    or float(getattr(row, "weather_coverage_24h")) < 90.0
                    or any(
                        not 90.0 <= float(weather_coverage[
                            feature_builder.OBSERVED_7D_IMPUTABLE_FEATURES[name]
                        ]) < 100.0
                        for name in missing_set
                    )
                ):
                    raise CandidateBundleError("candidate_weather_7d_imputation_eligibility_invalid")
            insufficient_count += 1
        else:
            raise CandidateBundleError("candidate_row_data_status_invalid")
        provenance = getattr(row, "availability_provenance")
        methods = getattr(row, "availability_method")
        if not isinstance(provenance, dict) or set(provenance) != set(
            ROW_PROVENANCE_COMPONENTS.values()
        ):
            raise CandidateBundleError("candidate_availability_provenance_invalid")
        if not isinstance(methods, dict) or set(methods) != set(LINEAGE_COMPONENTS):
            raise CandidateBundleError("candidate_availability_method_invalid")
        for component in LINEAGE_COMPONENTS:
            component_provenance = provenance[ROW_PROVENANCE_COMPONENTS[component]]
            component_lineage = lineage[component]
            if not isinstance(component_provenance, dict):
                raise CandidateBundleError("candidate_component_provenance_invalid")
            if (
                methods[component] != component_lineage.get("availability_method")
                or component_provenance.get("availability_method") != methods[component]
                or component_provenance.get("attestation_sha256")
                != component_lineage.get("attestation_sha256")
                or component_provenance.get("coverage_status")
                != component_lineage.get("coverage")
                or component_provenance.get("component_available_at_utc")
                != component_lineage.get("component_available_at_utc")
            ):
                raise CandidateBundleError("candidate_component_provenance_pin_mismatch")
            count = component_provenance.get("contributing_record_count")
            if type(count) is not int or count < 0:
                raise CandidateBundleError("candidate_component_contributor_count_invalid")
            if not _available_time_not_after(
                component_provenance.get("max_available_at_utc"), issue_time,
            ):
                raise CandidateBundleError("candidate_contributing_record_available_after_issue")

    if len(frame) != int(summary.get("row_count", -1)):
        raise CandidateBundleError("candidate_summary_row_count_mismatch")
    if ready_count != int(summary.get("ready_row_count", -1)):
        raise CandidateBundleError("candidate_summary_ready_count_mismatch")
    if insufficient_count != int(summary.get("insufficient_data_row_count", -1)):
        raise CandidateBundleError("candidate_summary_insufficient_count_mismatch")
    return snapshot_id, columns


def _manifest_from_frame(
    frame: pd.DataFrame,
    summary: dict[str, Any],
    candidate_id: str,
    artifact_hash: str,
    artifact_bytes: int,
    columns: list[str],
) -> dict[str, Any]:
    _validate_local_contracts()
    contract = contracts._read_contract(
        contracts.COMBINED_FEATURE_CONTRACT_PATH,
        contracts.COMBINED_FEATURE_CONTRACT_ID,
    )
    statuses = frame["data_status"].value_counts().to_dict()
    issue_time = summary["issue_time_utc"]
    issue = pd.Timestamp(issue_time)
    return {
        "schema_version": 1,
        "candidate_schema_id": SCHEMA_ID,
        "bundle_kind": "feature_candidate",
        "candidate_id": candidate_id,
        "status": "complete",
        "feature_contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_version": contract.get("feature_version"),
        "feature_contract_sha256": contracts.COMBINED_FEATURE_CONTRACT_SHA256,
        "label_contract_id": contracts.LABEL_CONTRACT_ID,
        "label_contract_sha256": contracts.LABEL_CONTRACT_SHA256,
        "issue_time_utc": issue_time,
        "target_window": {
            "start_inclusive_utc": issue_time,
            "end_exclusive_utc": (issue + pd.Timedelta(hours=24)).isoformat().replace(
                "+00:00", "Z",
            ),
        },
        "feature_snapshot_id": summary["feature_snapshot_id"],
        "predictor_columns": list(PREDICTORS),
        "columns": columns,
        "metadata_columns": [column for column in columns if column not in PREDICTORS],
        "component_lineage": summary["component_lineage"],
        "gold_grid_metadata": summary["gold_grid_metadata"],
        "artifact": {
            "path": ARTIFACT_NAME,
            "format": "parquet",
            "sha256": artifact_hash,
            "bytes": artifact_bytes,
            "row_count": int(len(frame)),
            "pandas_dtypes": {column: str(frame[column].dtype) for column in columns},
        },
        "artifacts": [{
            "role": "unlabeled_feature_rows",
            "path": ARTIFACT_NAME,
            "format": "parquet",
            "sha256": artifact_hash,
            "bytes": artifact_bytes,
            "row_count": int(len(frame)),
        }],
        "row_count": int(len(frame)),
        "data_status_counts": {
            "ready": int(statuses.get("ready", 0)),
            "insufficient_data": int(statuses.get("insufficient_data", 0)),
        },
        "training_ready": False,
        "labels_attached": False,
        "label_columns_present": [],
        "execution_boundary": {
            "candidate_writer_provider_client_used": False,
            "trusted_verifier_activity": "caller_supplied_not_observed",
        },
        "source_evidence_reverified_on_read": False,
        "lineage_claim_semantics": LINEAGE_CLAIMS_ONLY,
        "manifest_authentication": "unsigned_local_self_consistency_only",
    }


def _write_json(path: Path, value: dict[str, Any]) -> None:
    payload = json.dumps(
        value, ensure_ascii=False, allow_nan=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    with path.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())


def _cleanup_owned_directory(directory: Path, allowed_files: set[str]) -> None:
    """Remove only direct files we created; preserve anything unexpected."""
    try:
        safe_directory = _confined_existing(directory, "candidate_cleanup_directory")
        if not safe_directory.is_dir():
            return
        with os.scandir(safe_directory) as stream:
            entries = list(stream)
        for entry in entries:
            if entry.name not in allowed_files:
                return
            info = entry.stat(follow_symlinks=False)
            if _is_reparse(info) or not stat.S_ISREG(info.st_mode):
                return
        for entry in entries:
            (safe_directory / entry.name).unlink()
        safe_directory.rmdir()
    except (OSError, CandidateBundleError):
        # An unexpected or inaccessible path is retained for manual inspection.
        return


def create_candidate_bundle(
    *,
    issue_time_utc: str,
    gold_run_id: str,
    forecast_vintage_id: str,
    historical_weather_bundle_id: str,
    fire_history_bundle_id: str,
    trusted_source_evidence_verifier: Any = None,
    execute: bool = False,
) -> dict[str, Any]:
    """Build and validate one local candidate; persist only when execute=True.

    Default behavior is a no-write dry run: local source bundles are verified
    and features are assembled in memory, but no candidate data is written. The
    caller-supplied evidence verifier should use local evidence only; this API
    cannot enforce or observe that callback's network behavior.
    """
    if type(execute) is not bool:
        raise CandidateBundleError("candidate_execute_flag_must_be_boolean")
    frame, summary = assembler.build_features_from_local_bundles(
        issue_time_utc=issue_time_utc,
        gold_run_id=gold_run_id,
        forecast_vintage_id=forecast_vintage_id,
        historical_weather_bundle_id=historical_weather_bundle_id,
        fire_history_bundle_id=fire_history_bundle_id,
        trusted_source_evidence_verifier=trusted_source_evidence_verifier,
    )
    result = _result_without_unverified_activity_claims(summary)
    result.update({
        "command": "combined-v2-candidate-bundle",
        "candidate_schema_id": SCHEMA_ID,
        "training_ready": False,
        "labels_attached": False,
        "writes_performed": False,
        "candidate_bundle_written": False,
        "candidate_writer_provider_client_used": False,
        "trusted_verifier_activity": "caller_supplied_not_observed",
        "source_evidence_reverified_on_read": False,
        "lineage_claim_semantics": LINEAGE_CLAIMS_ONLY,
        "manifest_authentication": "unsigned_local_self_consistency_only",
    })
    if frame is None:
        result["candidate_bundle_status"] = "blocked"
        return result

    snapshot_id, columns = _validate_frame(frame, summary)
    candidate_id = f"candidate_v3_{snapshot_id}"
    result["candidate_id"] = candidate_id
    result["candidate_bundle_path"] = (
        CANDIDATE_ROOT.relative_to(ROOT).as_posix() + "/" + candidate_id
    )
    result["candidate_bundle_status"] = "dry_run_validated"
    if not execute:
        return result

    # Serialize once in a confined staging directory. The bundle helper
    # rebuilds the hash-bound manifest from those exact bytes before publish.
    candidate_root = _ensure_directory(CANDIDATE_ROOT, "candidate_root")
    stage_parent = _ensure_directory(CANDIDATE_ROOT.parent, "candidate_stage_parent")
    final_dir = candidate_root / candidate_id
    if final_dir.exists():
        raise CandidateBundleError("candidate_bundle_already_exists_no_overwrite")
    stage = stage_parent / f".candidate-stage-{candidate_id}-{uuid.uuid4().hex}"
    published = False
    try:
        stage.mkdir()
        _confined_existing(stage, "candidate_staging_directory")
        staged_artifact = stage / ARTIFACT_NAME
        frame.to_parquet(staged_artifact, index=False, engine="pyarrow")
        artifact_hash, artifact_bytes = _sha256_file(staged_artifact)
        if artifact_bytes <= 0 or artifact_bytes > MAX_ARTIFACT_BYTES:
            raise CandidateBundleError("candidate_artifact_size_invalid")
        read_back_frame = _read_verified_parquet(staged_artifact, artifact_hash)
        read_back_snapshot, read_back_columns = _validate_frame(read_back_frame, summary)
        if read_back_snapshot != snapshot_id or read_back_columns != columns:
            raise CandidateBundleError("candidate_artifact_semantic_validation_failed")
        manifest = _manifest_from_frame(
            read_back_frame, summary, candidate_id, artifact_hash, artifact_bytes,
            read_back_columns,
        )
        _validate_manifest(manifest, candidate_id)
        _write_json(stage / "manifest.json", manifest)
        _atomic_rename_directory_noreplace(stage, final_dir)
        published = True
    except CandidateBundleError:
        if not published:
            _cleanup_owned_directory(
                stage, {ARTIFACT_NAME, "manifest.json"},
            )
        raise
    except Exception as error:
        if not published:
            _cleanup_owned_directory(
                stage, {ARTIFACT_NAME, "manifest.json"},
            )
        raise CandidateBundleError(
            f"candidate_publication_failed:{type(error).__name__}"
        ) from error
    except BaseException:
        if not published:
            _cleanup_owned_directory(
                stage, {ARTIFACT_NAME, "manifest.json"},
            )
        raise

    result.update({
        "status": "candidate_bundle_written",
        "candidate_bundle_status": "complete",
        "candidate_bundle_written": True,
        "writes_performed": True,
        "candidate_bundle_path": (
            CANDIDATE_ROOT.relative_to(ROOT).as_posix() + "/" + candidate_id
        ),
        "artifact_sha256": artifact_hash,
        "artifact_bytes": artifact_bytes,
        "source_evidence_reverified_on_read": False,
        "lineage_claim_semantics": LINEAGE_CLAIMS_ONLY,
    })
    return result


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise CandidateBundleError("candidate_manifest_duplicate_key")
        result[key] = value
    return result


def _validate_manifest(manifest: Any, candidate_id: str) -> dict[str, Any]:
    _validate_local_contracts()
    if not isinstance(manifest, dict):
        raise CandidateBundleError("candidate_manifest_not_object")
    if set(manifest) != MANIFEST_FIELDS:
        raise CandidateBundleError("candidate_manifest_fields_invalid")
    if (
        type(manifest.get("schema_version")) is not int
        or manifest.get("schema_version") != 1
        or manifest.get("candidate_schema_id") != SCHEMA_ID
    ):
        raise CandidateBundleError("candidate_manifest_schema_mismatch")
    if manifest.get("candidate_id") != candidate_id or manifest.get("status") != "complete":
        raise CandidateBundleError("candidate_manifest_identity_or_status_invalid")
    if manifest.get("bundle_kind") != "feature_candidate":
        raise CandidateBundleError("candidate_bundle_kind_invalid")
    if manifest.get("feature_contract_id") != contracts.COMBINED_FEATURE_CONTRACT_ID:
        raise CandidateBundleError("candidate_feature_contract_id_mismatch")
    if manifest.get("feature_contract_sha256") != contracts.COMBINED_FEATURE_CONTRACT_SHA256:
        raise CandidateBundleError("candidate_feature_contract_hash_mismatch")
    contract = contracts._read_contract(
        contracts.COMBINED_FEATURE_CONTRACT_PATH,
        contracts.COMBINED_FEATURE_CONTRACT_ID,
    )
    if manifest.get("feature_contract_version") != contract.get("feature_version"):
        raise CandidateBundleError("candidate_feature_contract_version_mismatch")
    if manifest.get("label_contract_id") != contracts.LABEL_CONTRACT_ID:
        raise CandidateBundleError("candidate_label_contract_id_mismatch")
    if manifest.get("label_contract_sha256") != contracts.LABEL_CONTRACT_SHA256:
        raise CandidateBundleError("candidate_label_contract_hash_mismatch")
    if manifest.get("predictor_columns") != list(PREDICTORS):
        raise CandidateBundleError("candidate_predictor_order_mismatch")
    if manifest.get("training_ready") is not False or manifest.get("labels_attached") is not False:
        raise CandidateBundleError("candidate_must_remain_unlabeled_and_not_training_ready")
    if manifest.get("label_columns_present") != []:
        raise CandidateBundleError("candidate_label_columns_forbidden")
    if manifest.get("execution_boundary") != {
        "candidate_writer_provider_client_used": False,
        "trusted_verifier_activity": "caller_supplied_not_observed",
    }:
        raise CandidateBundleError("candidate_execution_boundary_invalid")
    if (
        manifest.get("source_evidence_reverified_on_read") is not False
        or manifest.get("lineage_claim_semantics") != LINEAGE_CLAIMS_ONLY
        or manifest.get("manifest_authentication")
        != "unsigned_local_self_consistency_only"
    ):
        raise CandidateBundleError("candidate_lineage_trust_boundary_invalid")
    issue_time = _canonical_issue_time(manifest.get("issue_time_utc"))
    if issue_time != manifest.get("issue_time_utc"):
        raise CandidateBundleError("candidate_issue_time_not_canonical_utc")
    lineage = manifest.get("component_lineage")
    pins = _lineage_pins(lineage)
    try:
        snapshot_id = contracts.combined_feature_snapshot_id(issue_time, pins)
    except (TypeError, ValueError) as error:
        raise CandidateBundleError("candidate_snapshot_pins_invalid") from error
    if (
        snapshot_id != manifest.get("feature_snapshot_id")
        or candidate_id != f"candidate_v3_{snapshot_id}"
    ):
        raise CandidateBundleError("candidate_snapshot_id_mismatch")
    target = manifest.get("target_window")
    expected_end = (pd.Timestamp(issue_time) + pd.Timedelta(hours=24)).isoformat().replace(
        "+00:00", "Z",
    )
    if not isinstance(target, dict) or target != {
        "start_inclusive_utc": issue_time,
        "end_exclusive_utc": expected_end,
    }:
        raise CandidateBundleError("candidate_target_window_mismatch")
    columns = manifest.get("columns")
    if (
        not isinstance(columns, list)
        or not all(isinstance(column, str) for column in columns)
        or len(columns) != len(set(columns))
        or columns != list(EXPECTED_FRAME_COLUMNS)
        or not REQUIRED_METADATA_COLUMNS.issubset(columns)
        or not set(PREDICTORS).issubset(columns)
        or set(columns) & FORBIDDEN_LABEL_COLUMNS
        or any(column.startswith(("label_", "outcome_")) for column in columns)
    ):
        raise CandidateBundleError("candidate_manifest_columns_invalid")
    if manifest.get("metadata_columns") != [
        column for column in columns if column not in PREDICTORS
    ]:
        raise CandidateBundleError("candidate_metadata_columns_mismatch")
    artifact = manifest.get("artifact")
    artifacts = manifest.get("artifacts")
    if (
        not isinstance(artifact, dict)
        or set(artifact) != ARTIFACT_FIELDS
        or not isinstance(artifacts, list)
        or len(artifacts) != 1
    ):
        raise CandidateBundleError("candidate_manifest_artifacts_invalid")
    expected_artifact = {
        "role": "unlabeled_feature_rows",
        "path": ARTIFACT_NAME,
        "format": "parquet",
        "sha256": artifact.get("sha256"),
        "bytes": artifact.get("bytes"),
        "row_count": artifact.get("row_count"),
    }
    if (
        artifact.get("path") != ARTIFACT_NAME
        or artifact.get("format") != "parquet"
        or not isinstance(artifact.get("sha256"), str)
        or not re.fullmatch(r"[0-9a-f]{64}", artifact["sha256"])
        or type(artifact.get("bytes")) is not int
        or not 0 < artifact["bytes"] <= MAX_ARTIFACT_BYTES
        or type(artifact.get("row_count")) is not int
        or artifact["row_count"] <= 0
        or artifacts[0] != expected_artifact
        or type(manifest.get("row_count")) is not int
        or manifest.get("row_count") != artifact.get("row_count")
    ):
        raise CandidateBundleError("candidate_manifest_artifact_pin_invalid")
    counts = manifest.get("data_status_counts")
    if (
        not isinstance(counts, dict)
        or set(counts) != {"ready", "insufficient_data"}
        or any(type(count) is not int or count < 0 for count in counts.values())
        or sum(counts.values()) != manifest["row_count"]
    ):
        raise CandidateBundleError("candidate_manifest_status_counts_invalid")
    dtypes = artifact.get("pandas_dtypes")
    if (
        not isinstance(dtypes, dict)
        or set(dtypes) != set(columns)
        or any(not isinstance(dtype, str) for dtype in dtypes.values())
        or any(dtypes.get(column) != "float32" for column in PREDICTORS)
    ):
        raise CandidateBundleError("candidate_manifest_dtypes_invalid")
    gold = manifest.get("gold_grid_metadata")
    if (
        not isinstance(gold, dict)
        or set(gold) != GOLD_METADATA_FIELDS
        or type(gold.get("eligible_grid_count")) is not int
        or gold.get("eligible_grid_count") != manifest["row_count"]
        or not isinstance(gold.get("eligible_grid_mapping_sha256"), str)
        or not re.fullmatch(r"[0-9a-f]{64}", gold["eligible_grid_mapping_sha256"])
    ):
        raise CandidateBundleError("candidate_manifest_gold_metadata_invalid")
    return manifest


def read_candidate_bundle(candidate_id: str) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read one immutable candidate after rechecking its manifest and bytes."""
    if not isinstance(candidate_id, str) or not CANDIDATE_ID_RE.fullmatch(candidate_id):
        raise CandidateBundleError("candidate_id_invalid")
    bundle_dir = _confined_existing(CANDIDATE_ROOT / candidate_id, "candidate_bundle")
    if not bundle_dir.is_dir():
        raise CandidateBundleError("candidate_bundle_not_directory")
    manifest_path = _confined_existing(bundle_dir / "manifest.json", "candidate_manifest")
    if not manifest_path.is_file() or manifest_path.stat().st_size > MAX_MANIFEST_BYTES:
        raise CandidateBundleError("candidate_manifest_missing_or_too_large")
    try:
        with manifest_path.open("rb") as stream:
            raw_manifest = stream.read(MAX_MANIFEST_BYTES + 1)
        if len(raw_manifest) > MAX_MANIFEST_BYTES:
            raise CandidateBundleError("candidate_manifest_missing_or_too_large")
        manifest = json.loads(raw_manifest.decode("utf-8"), object_pairs_hook=_strict_object)
    except CandidateBundleError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise CandidateBundleError("candidate_manifest_unreadable") from error
    manifest = _validate_manifest(manifest, candidate_id)
    artifact_path = _confined_existing(bundle_dir / ARTIFACT_NAME, "candidate_artifact")
    if not artifact_path.is_file() or artifact_path.stat().st_size != manifest["artifact"]["bytes"]:
        raise CandidateBundleError("candidate_artifact_size_mismatch")
    try:
        frame = _read_verified_parquet(artifact_path, manifest["artifact"]["sha256"])
    except CandidateBundleError:
        raise
    except (OSError, ImportError, ValueError, TypeError) as error:
        raise CandidateBundleError("candidate_artifact_unreadable") from error
    if list(frame.columns) != manifest["columns"]:
        raise CandidateBundleError("candidate_artifact_schema_mismatch")
    if len(frame) != manifest["row_count"]:
        raise CandidateBundleError("candidate_artifact_row_count_mismatch")
    for column, expected_dtype in manifest["artifact"].get("pandas_dtypes", {}).items():
        if column not in frame.columns or str(frame[column].dtype) != expected_dtype:
            raise CandidateBundleError("candidate_artifact_dtype_mismatch")
    summary = {
        "status": "feature_table_built_in_memory",
        "feature_contract_id": manifest["feature_contract_id"],
        "feature_contract_sha256": manifest["feature_contract_sha256"],
        "label_contract_id": manifest["label_contract_id"],
        "label_contract_sha256": manifest["label_contract_sha256"],
        "issue_time_utc": manifest["issue_time_utc"],
        "feature_snapshot_id": manifest["feature_snapshot_id"],
        "predictor_columns": manifest["predictor_columns"],
        "component_lineage": manifest["component_lineage"],
        "gold_grid_metadata": manifest["gold_grid_metadata"],
        "row_count": manifest["row_count"],
        "ready_row_count": manifest["data_status_counts"]["ready"],
        "insufficient_data_row_count": manifest["data_status_counts"]["insufficient_data"],
        "training_ready": False,
        "labels_attached": False,
        "writes_performed": False,
        "candidate_writer_provider_client_used": False,
        "trusted_verifier_activity": "caller_supplied_not_observed",
        "source_evidence_reverified_on_read": False,
        "lineage_claim_semantics": LINEAGE_CLAIMS_ONLY,
        "manifest_authentication": "unsigned_local_self_consistency_only",
    }
    snapshot_id, columns = _validate_frame(frame, summary)
    if snapshot_id != manifest["feature_snapshot_id"] or columns != manifest["columns"]:
        raise CandidateBundleError("candidate_artifact_semantic_validation_failed")
    actual_counts = frame["data_status"].value_counts().to_dict()
    if {
        "ready": int(actual_counts.get("ready", 0)),
        "insufficient_data": int(actual_counts.get("insufficient_data", 0)),
    } != manifest["data_status_counts"]:
        raise CandidateBundleError("candidate_artifact_status_counts_mismatch")
    return frame, manifest
