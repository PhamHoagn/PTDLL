"""Structural-only projection of the combined-v3 imputer output.

This module is an in-memory adapter, not a verifier or trainer. It projects
only the pinned 26 v3 predictors into each returned ``X`` matrix, separates
supervised ``y`` and non-label metadata, and withholds test features and labels.
It cannot verify source authenticity, settled-label proofs, cohort completeness,
or authorize model training/scoring. All returned results stay execution-disabled.
"""
from __future__ import annotations

import hashlib
import json
import math
import numbers
import re
from copy import deepcopy
from typing import Any

import numpy as np
import pandas as pd

from wildfire_prospective_contracts import (
    COMBINED_FEATURE_CONTRACT_ID,
    COMBINED_FEATURE_CONTRACT_SHA256,
    COMBINED_PREDICTOR_COLUMNS,
    canonical_combined_issue_time,
)


ROW_KEY_COLUMNS = (
    "grid_id",
    "issue_time_utc",
    "source_vintage_id",
    "feature_snapshot_id",
)
GRID_ISSUE_KEY_COLUMNS = ("grid_id", "issue_time_utc")
SUPERVISED_PARTITIONS = ("train", "calibration", "validation", "test")
FIT_SELECTION_PARTITIONS = ("train", "calibration", "validation")
OUTPUT_PARTITIONS = ("train", "calibration", "validation")
ALLOWED_PARTITIONS = frozenset((*SUPERVISED_PARTITIONS, "scoring"))
TEST_KEY_HASH_DOMAIN = b"wildfire-combined-v3-test-row-keys-v1\n"
MATRIX_HASH_DOMAIN = b"wildfire-combined-v3-post-imputation-model-matrix-v1\n"
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
IMPUTER_MINIMUM_SUPPORT = {"rows_per_feature": 20, "issue_times_per_feature": 5}
_PREDICTORS = tuple(COMBINED_PREDICTOR_COLUMNS)
IMPUTABLE_FEATURES = frozenset({
    "observed_precipitation_sum_prev7d_mm",
    "observed_temperature_mean_prev7d_c",
    "observed_humidity_mean_prev7d_pct",
})
IMPUTATION_STRATEGIES = {
    "observed_precipitation_sum_prev7d_mm": "median_of_positive_complete_train_values",
    "observed_temperature_mean_prev7d_c": "median_of_complete_train_values",
    "observed_humidity_mean_prev7d_pct": "median_of_complete_train_values",
}
METADATA_COLUMNS = (
    *ROW_KEY_COLUMNS,
    "partition",
    "feature_contract_id",
    "feature_contract_sha256",
    "model_data_status",
    "is_synthetic",
    "data_status",
    "reason_code",
    "model_reason_code",
    "candidate_manifest_sha256",
    "candidate_artifact_sha256",
    "target_start_utc",
    "target_end_exclusive_utc",
    "label_available_at_utc",
    "source_asof_status",
    "fire_source_status",
    "weather_coverage_24h",
    "weather_coverage_7d",
    "weather_variable_coverage_24h",
    "weather_variable_coverage_7d",
    "label_evaluation_as_of_utc",
    "missing_features",
    "imputed_features",
    "source_verifier_result_status",
    "source_verifier_result_sha256",
    "settlement_verifier_result_status",
    "settlement_verifier_result_sha256",
    "cohort_binding_contract_sha256",
    "evaluation_policy_sha256",
    "split_purge_result_status",
    "issue_time_partition_membership_sha256",
    "purge_result_sha256",
    "split_purge_verifier_result_sha256",
)
SUPERVISED_METADATA_COLUMNS = frozenset({
    "label_available_at_utc",
    "label_evaluation_as_of_utc",
    "settlement_verifier_result_status",
    "settlement_verifier_result_sha256",
})
COMMON_METADATA_COLUMNS = tuple(
    name for name in METADATA_COLUMNS if name not in SUPERVISED_METADATA_COLUMNS
)


class ModelMatrixError(ValueError):
    """Stable structural failure while projecting v3 imputer rows."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _canonical_issue_time(value: Any) -> str:
    """Return explicit UTC-Z whole-second issue time at the daily 00Z slot."""
    try:
        return canonical_combined_issue_time(value)
    except ValueError as error:
        raise ModelMatrixError(str(error)) from error


def _required_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ModelMatrixError(f"model_matrix_{field}_invalid")
    return value


def _require_sha256(value: Any, field: str) -> str:
    if not isinstance(value, str) or SHA256_RE.fullmatch(value) is None:
        raise ModelMatrixError(f"model_matrix_{field}_sha256_invalid")
    return value


def _explicit_utc_timestamp(value: Any, field: str) -> pd.Timestamp:
    try:
        parsed = pd.Timestamp(value)
    except (OverflowError, TypeError, ValueError) as error:
        raise ModelMatrixError(f"model_matrix_{field}_invalid") from error
    if (pd.isna(parsed) or parsed.tzinfo is None
            or parsed.utcoffset() != pd.Timedelta(0)):
        raise ModelMatrixError(f"model_matrix_{field}_must_be_explicit_utc")
    return parsed.tz_convert("UTC")


def _canonical_explicit_utc(value: Any, field: str) -> str:
    return _explicit_utc_timestamp(value, field).isoformat().replace("+00:00", "Z")


def _settled_target(label_status: Any, detection_any: Any) -> int:
    if (not isinstance(label_status, str)
            or label_status not in {"positive_settled", "negative_settled"}):
        raise ModelMatrixError("model_matrix_supervised_label_not_settled")
    if (isinstance(detection_any, (bool, np.bool_))
            or not isinstance(detection_any, numbers.Real)
            or not math.isfinite(float(detection_any))
            or float(detection_any) not in {0.0, 1.0}):
        raise ModelMatrixError("model_matrix_settled_target_not_binary")
    target = int(detection_any)
    expected = 1 if label_status == "positive_settled" else 0
    if target != expected:
        raise ModelMatrixError("model_matrix_settled_label_target_mismatch")
    return target


def _project_x(rows: pd.DataFrame) -> pd.DataFrame:
    """Return an ordered float32 matrix containing exactly the v3 predictors."""
    for name in _PREDICTORS:
        dtype = rows[name].dtype
        if (not pd.api.types.is_numeric_dtype(dtype)
                or pd.api.types.is_bool_dtype(dtype)):
            raise ModelMatrixError("model_matrix_predictor_dtype_invalid")
    try:
        values64 = rows.loc[:, list(_PREDICTORS)].to_numpy(
            dtype=np.float64, na_value=np.nan,
        )
    except (TypeError, ValueError, OverflowError) as error:
        raise ModelMatrixError("model_matrix_predictors_not_numeric") from error
    if not np.isfinite(values64).all():
        raise ModelMatrixError("model_matrix_predictor_missing_or_nonfinite")
    with np.errstate(over="ignore", invalid="ignore"):
        values32 = values64.astype(np.float32)
    if not np.isfinite(values32).all():
        raise ModelMatrixError("model_matrix_predictor_not_finite_float32")
    return pd.DataFrame(values32, columns=list(_PREDICTORS))


def _metadata(rows: pd.DataFrame) -> pd.DataFrame:
    """Keep only explicitly allowlisted, label-free row metadata."""
    selected = [name for name in METADATA_COLUMNS if name in rows.columns]
    result = rows.loc[:, selected].copy(deep=True)
    result["issue_time_utc"] = [
        _canonical_issue_time(value) for value in result["issue_time_utc"]
    ]
    for field in (
        "target_start_utc", "target_end_exclusive_utc", "label_available_at_utc",
        "label_evaluation_as_of_utc",
    ):
        if field not in result.columns:
            continue
        result[field] = [
            None if value is None or value is pd.NA or pd.isna(value)
            else _canonical_explicit_utc(value, field)
            for value in result[field]
        ]
    return result.reset_index(drop=True)


def _approved_matrix_preflight() -> dict[str, Any]:
    """Require the repository's current read-only gate before touching row values."""
    try:
        from wildfire_combined_v3_training_plan import create_plan

        plan = create_plan()
    except Exception as error:
        raise ModelMatrixError("model_matrix_preflight_unavailable") from error
    if not isinstance(plan, dict):
        raise ModelMatrixError("model_matrix_preflight_invalid")
    acceptance = plan.get("acceptance")
    required_acceptance = (
        "source_asof_verified",
        "candidate_inventory_completeness_verified",
        "settled_labels_verified",
        "maturity_and_opportunity_proofs_verified",
        "class_support_verified",
        "model_matrix_preparation_ready",
    )
    if (plan.get("matrix_preparation_ready") is not True
            or not isinstance(acceptance, dict)
            or any(acceptance.get(name) is not True for name in required_acceptance)):
        raise ModelMatrixError("model_matrix_preflight_not_ready")
    execution = plan.get("execution")
    execution_flags = (
        "label_rows_read", "proof_rows_read", "trainer_invoked",
        "model_deserialized", "scores_computed", "provider_requests_performed",
        "network_requests_performed", "writes_performed",
    )
    if (not isinstance(execution, dict)
            or any(execution.get(name) is not False for name in execution_flags)):
        raise ModelMatrixError("model_matrix_preflight_execution_state_invalid")
    candidate_inventory = plan.get("candidate_inventory")
    split_result = plan.get("split_purge_result")
    if (not isinstance(candidate_inventory, dict)
            or candidate_inventory.get("status") != "computed"
            or candidate_inventory.get("complete_local_root_scan") is not True
            or not isinstance(split_result, dict)
            or split_result.get("status") != "computed"):
        raise ModelMatrixError("model_matrix_preflight_inventory_or_split_invalid")
    return plan


def _percent(value: Any, field: str) -> float:
    if (isinstance(value, (bool, np.bool_))
            or not isinstance(value, numbers.Real)
            or not math.isfinite(float(value))
            or not 0.0 <= float(value) <= 100.0):
        raise ModelMatrixError(f"model_matrix_{field}_invalid")
    return float(value)


def _validate_weather_coverage(row: pd.Series) -> None:
    if _percent(row["weather_coverage_24h"], "weather_coverage_24h") < 90.0:
        raise ModelMatrixError("model_matrix_weather_coverage_below_minimum")
    if _percent(row["weather_coverage_7d"], "weather_coverage_7d") < 90.0:
        raise ModelMatrixError("model_matrix_weather_coverage_below_minimum")
    required_24h = {
        "temperature_2m_c", "relative_humidity_2m_pct",
        "precipitation_mm", "wind_speed_10m_ms",
    }
    required_7d = {
        "temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm",
    }
    for field, required_keys in (
        ("weather_variable_coverage_24h", required_24h),
        ("weather_variable_coverage_7d", required_7d),
    ):
        coverage = row[field]
        if not isinstance(coverage, dict) or not required_keys.issubset(coverage):
            raise ModelMatrixError("model_matrix_weather_variable_coverage_invalid")
        for name in required_keys:
            if _percent(coverage[name], "weather_variable_coverage") < 90.0:
                raise ModelMatrixError("model_matrix_weather_variable_coverage_below_minimum")


def _validate_lineage_claims(value: Any) -> dict[str, Any]:
    required = {
        "imputer_artifact_sha256", "fit_partition", "feature_contract_id",
        "feature_contract_sha256", "evaluation_policy_sha256",
        "cohort_binding_contract_sha256", "fit_row_keys_sha256",
        "trusted_input_bindings_sha256", "imputer_code_sha256",
        "minimum_support", "statistics_by_feature", "processed_matrix_sha256",
        "persistence_rule",
    }
    if not isinstance(value, dict) or not required.issubset(value):
        raise ModelMatrixError("model_matrix_imputer_lineage_missing_or_mismatched")
    for field in (
        "imputer_artifact_sha256", "evaluation_policy_sha256",
        "cohort_binding_contract_sha256", "fit_row_keys_sha256",
        "trusted_input_bindings_sha256", "imputer_code_sha256",
    ):
        _require_sha256(value.get(field), f"imputer_{field}")
    if (value.get("feature_contract_id") != COMBINED_FEATURE_CONTRACT_ID
            or value.get("feature_contract_sha256") != COMBINED_FEATURE_CONTRACT_SHA256
            or value.get("fit_partition") != "train"
            or not isinstance(value.get("persistence_rule"), str)
            or not value["persistence_rule"].strip()):
        raise ModelMatrixError("model_matrix_imputer_lineage_missing_or_mismatched")
    minimum = value.get("minimum_support")
    if minimum != IMPUTER_MINIMUM_SUPPORT:
        raise ModelMatrixError("model_matrix_imputer_support_claim_invalid")
    stats = value.get("statistics_by_feature")
    if not isinstance(stats, dict) or not set(stats).issubset(IMPUTABLE_FEATURES):
        raise ModelMatrixError("model_matrix_imputer_statistics_claim_invalid")
    for feature, record in stats.items():
        if (not isinstance(record, dict)
                or record.get("strategy") != IMPUTATION_STRATEGIES.get(feature)
                or isinstance(record.get("value"), bool)
                or not isinstance(record.get("value"), numbers.Real)
                or not math.isfinite(float(record["value"]))
                or (feature == "observed_precipitation_sum_prev7d_mm"
                    and float(record["value"]) <= 0.0)
                or type(record.get("support_rows")) is not int
                or record["support_rows"] < minimum["rows_per_feature"]
                or type(record.get("support_issue_times")) is not int
                or record["support_issue_times"] < minimum["issue_times_per_feature"]):
            raise ModelMatrixError("model_matrix_imputer_statistics_claim_invalid")
        _require_sha256(record.get("fit_row_keys_sha256"), "imputer_feature_fit_row_keys")
    processed_hash = value.get("processed_matrix_sha256")
    if processed_hash is not None:
        _require_sha256(processed_hash, "imputer_processed_matrix")
    return deepcopy(value)


def _test_key_summary(rows: pd.DataFrame) -> dict[str, Any]:
    keys = [
        {
            "grid_id": row.grid_id,
            "issue_time_utc": row.issue_time_utc,
            "source_vintage_id": row.source_vintage_id,
            "feature_snapshot_id": row.feature_snapshot_id,
        }
        for row in rows.loc[:, list(ROW_KEY_COLUMNS)].itertuples(index=False)
    ]
    keys.sort(key=lambda item: (
        item["issue_time_utc"], item["grid_id"], item["source_vintage_id"],
        item["feature_snapshot_id"],
    ))
    payload = json.dumps(
        keys, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"),
    ).encode("ascii")
    return {
        "row_keys": keys,
        "row_count": len(keys),
        "row_keys_sha256": hashlib.sha256(TEST_KEY_HASH_DOMAIN + payload).hexdigest(),
    }


def _jsonable(value: Any) -> Any:
    if value is None or value is pd.NA:
        return None
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        numeric = float(value)
        if not math.isfinite(numeric):
            raise ModelMatrixError("model_matrix_hash_value_nonfinite")
        return numeric
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, pd.Timestamp):
        if value.tzinfo is None or value.utcoffset() != pd.Timedelta(0):
            raise ModelMatrixError("model_matrix_hash_timestamp_invalid")
        return value.tz_convert("UTC").isoformat().replace("+00:00", "Z")
    if isinstance(value, str):
        return value
    if pd.isna(value):
        return None
    raise ModelMatrixError("model_matrix_hash_value_type_invalid")


def _post_imputation_matrix_sha256(
    partition: str,
    x: pd.DataFrame,
    y: pd.Series | None,
    metadata: pd.DataFrame,
) -> str:
    row_keys = [
        {name: str(value) for name, value in zip(ROW_KEY_COLUMNS, row)}
        for row in metadata.loc[:, list(ROW_KEY_COLUMNS)].itertuples(
            index=False, name=None,
        )
    ]
    metadata_records = [
        {name: _jsonable(value) for name, value in row.items()}
        for row in metadata.to_dict(orient="records")
    ]
    x_bytes = np.asarray(x.to_numpy(), dtype="<f4", order="C").tobytes(order="C")
    y_bytes = (
        np.asarray(y.to_numpy(), dtype="int8", order="C").tobytes(order="C")
        if y is not None else b""
    )
    payload = {
        "schema_version": 1,
        "partition": partition,
        "feature_contract_id": COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": COMBINED_FEATURE_CONTRACT_SHA256,
        "predictor_columns": list(_PREDICTORS),
        "row_keys": row_keys,
        "metadata": metadata_records,
        "x_sha256": hashlib.sha256(x_bytes).hexdigest(),
        "y_sha256": hashlib.sha256(y_bytes).hexdigest() if y is not None else None,
    }
    canonical = json.dumps(
        payload, ensure_ascii=True, allow_nan=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("ascii")
    return hashlib.sha256(MATRIX_HASH_DOMAIN + canonical).hexdigest()


def prepare_v3_model_matrix(imputer_output: pd.DataFrame) -> dict[str, Any]:
    """Project an approved, in-memory v3 cohort without fitting or scoring.

    The official read-only training preflight is checked before accessing any
    row values. This matrix adapter remains structural: it does not authenticate
    source or label proofs, run a trainer, deserialize a model, score, or write.
    Test rows are touched only for their four row-key fields and partition; test
    predictors, labels, candidate receipts, and other metadata are neither
    selected nor returned. Scoring rows are rejected until a dedicated
    score-batch preflight can bind their source receipts and model artifact.
    """
    if not isinstance(imputer_output, pd.DataFrame) or imputer_output.empty:
        raise ModelMatrixError("model_matrix_input_frame_missing_or_empty")
    if imputer_output.columns.has_duplicates:
        raise ModelMatrixError("model_matrix_input_columns_duplicate")

    plan = _approved_matrix_preflight()
    required = {
        *_PREDICTORS, *ROW_KEY_COLUMNS, "partition", *COMMON_METADATA_COLUMNS,
    }
    missing = required.difference(imputer_output.columns)
    if missing:
        raise ModelMatrixError("model_matrix_input_columns_missing")

    identity = imputer_output.loc[:, [*ROW_KEY_COLUMNS, "partition"]].copy(
        deep=True,
    ).reset_index(drop=True)
    identity["issue_time_utc"] = [
        _canonical_issue_time(value) for value in identity["issue_time_utc"]
    ]
    if not identity["partition"].map(
        lambda value: isinstance(value, str) and value in ALLOWED_PARTITIONS
    ).all():
        raise ModelMatrixError("model_matrix_partition_invalid")

    positions_by_partition = {
        partition: [
            position for position, value in enumerate(identity["partition"])
            if value == partition
        ]
        for partition in ALLOWED_PARTITIONS
    }
    if positions_by_partition["scoring"]:
        raise ModelMatrixError("model_matrix_scoring_requires_dedicated_preflight")
    has_fit_rows = any(positions_by_partition[name] for name in FIT_SELECTION_PARTITIONS)
    if has_fit_rows and any(
        not positions_by_partition[name] for name in FIT_SELECTION_PARTITIONS
    ):
        raise ModelMatrixError("model_matrix_required_fit_partition_empty")
    label_columns = {"label_status", "label_detection_any"}
    if has_fit_rows:
        if label_columns.difference(imputer_output.columns):
            raise ModelMatrixError("model_matrix_supervised_label_columns_missing")
        if SUPERVISED_METADATA_COLUMNS.difference(imputer_output.columns):
            raise ModelMatrixError("model_matrix_supervised_provenance_missing")
        if "label_evaluation_as_of_utc" not in imputer_output.columns:
            raise ModelMatrixError("model_matrix_supervised_provenance_missing")

    split_result = plan["split_purge_result"]
    local_inventory = plan["candidate_inventory"]
    assignments = split_result.get("assignments")
    split_inventory = split_result.get("candidate_issue_inventory")
    local_groups = local_inventory.get("candidate_issue_groups")
    cutoffs = split_result.get("split_cutoffs_utc")
    if (not isinstance(assignments, list) or not isinstance(split_inventory, list)
            or not isinstance(local_groups, list) or not isinstance(cutoffs, dict)):
        raise ModelMatrixError("model_matrix_preflight_bindings_missing")
    cutoff_names = (
        "train_start_utc", "train_end_exclusive_utc", "calibration_start_utc",
        "validation_start_utc", "test_start_utc", "test_end_exclusive_utc",
    )
    if any(not isinstance(cutoffs.get(name), str) for name in cutoff_names):
        raise ModelMatrixError("model_matrix_preflight_cutoffs_invalid")
    cutoffs = {
        name: _canonical_explicit_utc(cutoffs[name], f"split_{name}")
        for name in cutoff_names
    }
    assignment_by_issue: dict[str, dict[str, Any]] = {}
    inventory_by_issue: dict[str, dict[str, Any]] = {}
    local_group_by_issue: dict[str, dict[str, Any]] = {}
    try:
        for item in assignments:
            issue = _canonical_issue_time(item.get("issue_time_utc"))
            if issue in assignment_by_issue:
                raise ModelMatrixError("model_matrix_preflight_assignment_duplicate")
            assignment_by_issue[issue] = item
        for item in split_inventory:
            issue = _canonical_issue_time(item.get("issue_time_utc"))
            if issue in inventory_by_issue:
                raise ModelMatrixError("model_matrix_preflight_inventory_duplicate")
            inventory_by_issue[issue] = item
        for item in local_groups:
            issue = _canonical_issue_time(item.get("issue_time_utc"))
            if issue in local_group_by_issue:
                raise ModelMatrixError("model_matrix_preflight_local_group_duplicate")
            local_group_by_issue[issue] = item
    except AttributeError as error:
        raise ModelMatrixError("model_matrix_preflight_binding_record_invalid") from error
    if (set(assignment_by_issue) != set(inventory_by_issue)
            or set(inventory_by_issue) != set(local_group_by_issue)):
        raise ModelMatrixError("model_matrix_preflight_issue_sets_mismatch")

    policy_sha = _require_sha256(
        plan.get("evaluation_policy", {}).get("sha256"), "evaluation_policy",
    )
    cohort_sha = _require_sha256(
        plan.get("cohort_binding", {}).get("sha256"), "cohort_binding",
    )
    membership_sha = _require_sha256(
        split_result.get("issue_time_partition_membership_sha256"),
        "split_membership",
    )
    purge_sha = _require_sha256(split_result.get("purge_result_sha256"), "purge_result")
    split_result_sha = _require_sha256(
        split_result.get("result_sha256"), "split_purge_result",
    )

    identity_keys: set[tuple[str, str, str, str]] = set()
    grid_issue_keys: set[tuple[str, str]] = set()
    issue_identity: dict[str, tuple[str, str, str]] = {}
    vintage_issue: dict[str, str] = {}
    linkage_fields = (
        "candidate_manifest_sha256", "candidate_artifact_sha256",
        "target_start_utc", "target_end_exclusive_utc",
    )
    non_test_positions = [
        position for position, value in enumerate(identity["partition"])
        if value != "test"
    ]
    linkage = imputer_output.iloc[non_test_positions].loc[
        :, list(linkage_fields)
    ].copy(deep=True).reset_index(drop=True)
    linkage_position = {
        source_position: local_position
        for local_position, source_position in enumerate(non_test_positions)
    }
    for position, row in enumerate(identity.itertuples(index=False, name=None)):
        grid_id = _required_text(row[0], "grid_id")
        issue = row[1]
        source_vintage = _required_text(row[2], "source_vintage_id")
        snapshot = _required_text(row[3], "feature_snapshot_id")
        partition = row[4]
        full_key = (grid_id, issue, source_vintage, snapshot)
        grid_issue = (grid_id, issue)
        if full_key in identity_keys or grid_issue in grid_issue_keys:
            raise ModelMatrixError("model_matrix_row_key_duplicate")
        identity_keys.add(full_key)
        grid_issue_keys.add(grid_issue)
        this_issue_identity = (partition, source_vintage, snapshot)
        if issue in issue_identity and issue_identity[issue] != this_issue_identity:
            raise ModelMatrixError("model_matrix_issue_partition_or_snapshot_mixed")
        issue_identity[issue] = this_issue_identity
        if source_vintage in vintage_issue and vintage_issue[source_vintage] != issue:
            raise ModelMatrixError("model_matrix_source_vintage_reused_across_issues")
        vintage_issue[source_vintage] = issue

        if partition == "scoring":
            continue
        assignment = assignment_by_issue.get(issue)
        expected = inventory_by_issue.get(issue)
        local = local_group_by_issue.get(issue)
        if (not isinstance(assignment, dict) or not isinstance(expected, dict)
                or not isinstance(local, dict)
                or assignment.get("partition") != partition
                or assignment.get("feature_snapshot_id") != snapshot
                or expected.get("feature_snapshot_id") != snapshot
                or local.get("feature_snapshot_id") != snapshot
                or local.get("source_vintage_id") != source_vintage):
            raise ModelMatrixError("model_matrix_split_assignment_mismatch")
        if partition == "test":
            continue
        linkage_row = linkage_position[position]
        manifest_sha = _require_sha256(
            linkage.at[linkage_row, "candidate_manifest_sha256"], "candidate_manifest",
        )
        artifact_sha = _require_sha256(
            linkage.at[linkage_row, "candidate_artifact_sha256"], "candidate_artifact",
        )
        if (expected.get("candidate_manifest_sha256") != manifest_sha
                or expected.get("candidate_artifact_sha256") != artifact_sha
                or local.get("candidate_manifest_sha256") != manifest_sha
                or local.get("candidate_artifact_sha256") != artifact_sha):
            raise ModelMatrixError("model_matrix_candidate_hash_binding_mismatch")
        target_start = _canonical_explicit_utc(
            linkage.at[linkage_row, "target_start_utc"], "target_start_utc",
        )
        target_end = _canonical_explicit_utc(
            linkage.at[linkage_row, "target_end_exclusive_utc"],
            "target_end_exclusive_utc",
        )
        if (target_start != issue or target_end != (
                pd.Timestamp(issue) + pd.Timedelta(hours=24)
        ).isoformat().replace("+00:00", "Z")
                or target_start != local.get("target_start_utc")
                or target_end != local.get("target_end_exclusive_utc")):
            raise ModelMatrixError("model_matrix_target_window_binding_mismatch")
        partition_end = {
            "train": cutoffs["train_end_exclusive_utc"],
            "calibration": cutoffs["validation_start_utc"],
            "validation": cutoffs["test_start_utc"],
            "test": cutoffs["test_end_exclusive_utc"],
        }[partition]
        if target_end > partition_end:
            raise ModelMatrixError("model_matrix_target_window_crosses_partition")

    if not any(identity["partition"].eq("test")):
        test_positions: list[int] = []
    else:
        test_positions = positions_by_partition["test"]
    test_keys = identity.iloc[test_positions].loc[:, list(ROW_KEY_COLUMNS)].copy(
        deep=True,
    )
    test_summary = _test_key_summary(test_keys)

    lineage = _validate_lineage_claims(
        imputer_output.attrs.get("weather_imputer_lineage"),
    )
    if (lineage.get("evaluation_policy_sha256") != policy_sha
            or lineage.get("cohort_binding_contract_sha256") != cohort_sha):
        raise ModelMatrixError("model_matrix_imputer_contract_binding_mismatch")

    policy_cutoffs = {
        "train": cutoffs["train_end_exclusive_utc"],
        "calibration": cutoffs["validation_start_utc"],
        "validation": cutoffs["test_start_utc"],
    }
    for partition in FIT_SELECTION_PARTITIONS:
        positions = positions_by_partition[partition]
        if not positions:
            continue
        predictor_source = imputer_output.iloc[positions].loc[
            :, list(_PREDICTORS)
        ].reset_index(drop=True)
        metadata_source = imputer_output.iloc[positions].loc[
            :, [name for name in METADATA_COLUMNS if name in imputer_output.columns]
        ].reset_index(drop=True)
        if not metadata_source["feature_contract_id"].eq(
                COMBINED_FEATURE_CONTRACT_ID
        ).all():
            raise ModelMatrixError("model_matrix_feature_contract_id_mismatch")
        if not metadata_source["feature_contract_sha256"].eq(
                COMBINED_FEATURE_CONTRACT_SHA256
        ).all():
            raise ModelMatrixError("model_matrix_feature_contract_sha256_mismatch")
        if not metadata_source["model_data_status"].eq("ready").all():
            raise ModelMatrixError("model_matrix_imputer_output_not_ready")
        if not metadata_source["is_synthetic"].map(
            lambda value: isinstance(value, (bool, np.bool_)) and not bool(value)
        ).all():
            raise ModelMatrixError("model_matrix_synthetic_or_unknown_row_forbidden")
        for row_position, row in metadata_source.iterrows():
            for field in (
                "grid_id", "source_vintage_id", "feature_snapshot_id",
                "data_status", "reason_code", "model_reason_code",
                "source_asof_status", "fire_source_status",
                "source_verifier_result_status",
            ):
                _required_text(row[field], field)
            if (row["source_asof_status"] != "verified"
                    or row["fire_source_status"] != "verified_complete"
                    or row["source_verifier_result_status"] != "verified"):
                raise ModelMatrixError("model_matrix_source_provenance_not_verified")
            for field in (
                "candidate_manifest_sha256", "candidate_artifact_sha256",
                "source_verifier_result_sha256", "cohort_binding_contract_sha256",
                "evaluation_policy_sha256",
            ):
                _require_sha256(row[field], field)
            if (row["cohort_binding_contract_sha256"] != cohort_sha
                    or row["evaluation_policy_sha256"] != policy_sha):
                raise ModelMatrixError("model_matrix_row_contract_binding_mismatch")
            _validate_weather_coverage(row)
            missing_features = row["missing_features"]
            imputed_features = row["imputed_features"]
            if (not isinstance(missing_features, (list, tuple))
                    or any(name not in _PREDICTORS for name in missing_features)
                    or len(set(missing_features)) != len(missing_features)
                    or not isinstance(imputed_features, (list, tuple))
                    or any(name not in IMPUTABLE_FEATURES for name in imputed_features)
                    or len(set(imputed_features)) != len(imputed_features)
                    or not set(imputed_features).issubset(set(missing_features))):
                raise ModelMatrixError("model_matrix_imputation_eligibility_invalid")
            stats = lineage["statistics_by_feature"]
            if not set(imputed_features).issubset(stats):
                raise ModelMatrixError("model_matrix_imputer_feature_statistics_missing")
            for feature in imputed_features:
                source_variable = {
                    "observed_precipitation_sum_prev7d_mm": "precipitation_mm",
                    "observed_temperature_mean_prev7d_c": "temperature_2m_c",
                    "observed_humidity_mean_prev7d_pct": "relative_humidity_2m_pct",
                }[feature]
                coverage = row["weather_variable_coverage_7d"][source_variable]
                if not 90.0 <= float(coverage) < 100.0:
                    raise ModelMatrixError("model_matrix_imputed_feature_coverage_invalid")
                actual = predictor_source.at[row_position, feature]
                expected = lineage["statistics_by_feature"][feature]["value"]
                try:
                    with np.errstate(over="ignore", invalid="ignore"):
                        actual32 = np.float32(actual)
                        expected32 = np.float32(expected)
                except (TypeError, ValueError, OverflowError) as error:
                    raise ModelMatrixError("model_matrix_imputed_value_invalid") from error
                if (not np.isfinite(actual32) or not np.isfinite(expected32)
                        or actual32 != expected32):
                    raise ModelMatrixError("model_matrix_imputed_value_statistic_mismatch")

        if partition in FIT_SELECTION_PARTITIONS:
            for field in (
                "settlement_verifier_result_status",
                "settlement_verifier_result_sha256", "split_purge_result_status",
                "issue_time_partition_membership_sha256", "purge_result_sha256",
                "split_purge_verifier_result_sha256", "label_available_at_utc",
                "label_evaluation_as_of_utc",
            ):
                if field not in metadata_source.columns:
                    raise ModelMatrixError("model_matrix_supervised_provenance_missing")
            for _, row in metadata_source.iterrows():
                if (row["settlement_verifier_result_status"] != "verified"
                        or row["split_purge_result_status"] != "computed"):
                    raise ModelMatrixError("model_matrix_label_or_split_provenance_not_verified")
                for field in (
                    "settlement_verifier_result_sha256",
                    "issue_time_partition_membership_sha256", "purge_result_sha256",
                    "split_purge_verifier_result_sha256",
                ):
                    _require_sha256(row[field], field)
                if (row["issue_time_partition_membership_sha256"] != membership_sha
                        or row["purge_result_sha256"] != purge_sha
                        or row["split_purge_verifier_result_sha256"] != split_result_sha):
                    raise ModelMatrixError("model_matrix_split_proof_binding_mismatch")
                label_cutoff = policy_cutoffs[partition]
                evaluated_as_of = _canonical_explicit_utc(
                    row["label_evaluation_as_of_utc"], "label_evaluation_as_of_utc",
                )
                available_at = _canonical_explicit_utc(
                    row["label_available_at_utc"], "label_available_at_utc",
                )
                if evaluated_as_of != label_cutoff or available_at > label_cutoff:
                    raise ModelMatrixError("model_matrix_label_availability_cutoff_invalid")

    ordered_positions: dict[str, list[int]] = {}
    for partition in OUTPUT_PARTITIONS:
        positions = positions_by_partition[partition]
        if not positions:
            continue
        order = identity.iloc[positions].assign(_position=positions).sort_values(
            list(ROW_KEY_COLUMNS), kind="mergesort",
        )["_position"].tolist()
        ordered_positions[partition] = [int(position) for position in order]

    output: dict[str, Any] = {
        "schema_version": 1,
        "status": "matrix_prepared_execution_disabled",
        "matrix_preparation_ready": True,
        "training_ready": False,
        "scoring_ready": False,
        "execution_disabled": True,
        "structural_only": True,
        "authorization_granted": False,
        "feature_contract_id": COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": COMBINED_FEATURE_CONTRACT_SHA256,
        "predictor_columns": list(_PREDICTORS),
        "imputer_lineage_claims": lineage,
        "imputer_lineage_trust": "caller_supplied_unverified_claim_only",
        "partitions": {},
        "test_summary": test_summary,
        "post_imputation_model_matrix_sha256_by_partition": {},
        "post_imputation_model_matrix_sha256": None,
        "trust_boundary": {
            "source_authenticity_verified": False,
            "label_maturity_or_opportunity_verified": False,
            "cohort_completeness_verified": False,
            "training_or_scoring_authorized": False,
        },
        "execution": {
            "supervised_label_values_read_for_matrix_preparation": has_fit_rows,
            "test_label_values_read": False,
            "test_predictor_values_read": False,
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
    }

    for partition, positions in ordered_positions.items():
        predictor_rows = imputer_output.iloc[positions].loc[:, list(_PREDICTORS)]
        x = _project_x(predictor_rows).reset_index(drop=True)
        metadata_rows = imputer_output.iloc[positions].loc[
            :, [name for name in METADATA_COLUMNS if name in imputer_output.columns]
        ]
        metadata = _metadata(metadata_rows)
        label_rows = imputer_output.iloc[positions].loc[
            :, ["label_status", "label_detection_any"]
        ]
        targets = [
            _settled_target(row.label_status, row.label_detection_any)
            for row in label_rows.itertuples(index=False)
        ]
        y = pd.Series(targets, dtype="int8", name="target")
        matrix_hash = _post_imputation_matrix_sha256(
            partition, x, y, metadata,
        )
        output["partitions"][partition] = {"X": x, "y": y, "metadata": metadata}
        output["post_imputation_model_matrix_sha256_by_partition"][partition] = matrix_hash

    aggregate_payload = {
        "feature_contract_id": COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": COMBINED_FEATURE_CONTRACT_SHA256,
        "partition_sha256": output["post_imputation_model_matrix_sha256_by_partition"],
    }
    canonical_aggregate = json.dumps(
        aggregate_payload, ensure_ascii=True, allow_nan=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("ascii")
    output["post_imputation_model_matrix_sha256"] = hashlib.sha256(
        MATRIX_HASH_DOMAIN + canonical_aggregate
    ).hexdigest()
    return output
