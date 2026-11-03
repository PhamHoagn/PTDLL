"""Train-only preprocessing for the combined-v3 7-day weather gaps.

This module is an in-memory adapter only. It does not read provider data, write
artifacts, attach/verify labels, train a predictive model, or score forecasts.
Callers must supply rows already validated by a reviewed candidate-label
adapter. This helper checks the local candidate inventory and split, but does
not invoke source or settled-label verifiers; caller status/hash fields alone
cannot activate fit/apply while trainer integration remains unreviewed.
"""
from __future__ import annotations

import hashlib
import json
import math
import sys
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import pandas as pd

import wildfire_prospective_contracts as contracts
from wildfire_combined_v3_split_purge import (
    SplitPurgeError,
    verify_issue_time_split,
)


ROOT = Path(__file__).resolve().parent
EVALUATION_POLICY_PATH = ROOT / "contracts" / "operational_wildfire_evaluation_policy_v3.json"
COHORT_BINDING_PATH = ROOT / "contracts" / "wildfire_combined_v3_cohort_binding_v1.json"
FIT_DOMAIN = b"wildfire-combined-v3-weather-imputer-fit-v1\n"
ARTIFACT_DOMAIN = b"wildfire-combined-v3-weather-imputer-artifact-v1\n"
ROW_KEY_FIELDS = (
    "grid_id", "issue_time_utc", "source_vintage_id", "feature_snapshot_id",
)
MIN_FIT_ROWS = 20
MIN_FIT_ISSUE_TIMES = 5
IMPUTABLE_FEATURES = {
    "observed_precipitation_sum_prev7d_mm": {
        "source_variable": "precipitation_mm",
        "strategy": "median_of_positive_complete_train_values",
    },
    "observed_temperature_mean_prev7d_c": {
        "source_variable": "temperature_2m_c",
        "strategy": "median_of_complete_train_values",
    },
    "observed_humidity_mean_prev7d_pct": {
        "source_variable": "relative_humidity_2m_pct",
        "strategy": "median_of_complete_train_values",
    },
}
PREDICTORS = tuple(contracts.COMBINED_PREDICTOR_COLUMNS)
REQUIRED_FIT_COLUMNS = {
    *ROW_KEY_FIELDS, "partition", "label_status", "label_detection_any",
    "label_available_at_utc", "target_start_utc", "target_end_exclusive_utc",
    "feature_contract_id", "feature_contract_sha256",
    "candidate_manifest_sha256", "candidate_artifact_sha256",
    "source_verifier_result_status", "source_verifier_result_sha256",
    "settlement_verifier_result_status", "settlement_verifier_result_sha256",
    "cohort_binding_contract_sha256", "evaluation_policy_sha256",
    "split_purge_result_status", "issue_time_partition_membership_sha256",
    "purge_result_sha256", "split_purge_verifier_result_sha256",
    "source_asof_status", "fire_source_status", "is_synthetic",
    "weather_coverage_24h", "weather_coverage_7d",
    "weather_variable_coverage_24h", "weather_variable_coverage_7d",
    "missing_features", "data_status", "reason_code", *PREDICTORS,
}
REQUIRED_ARTIFACT_PIN_FIELDS = {
    "feature_contract_id",
    "feature_contract_sha256",
    "fit_partition",
    "fit_row_keys_sha256",
    "minimum_support",
    "statistics_by_feature",
    "imputer_code_sha256",
    "artifact_sha256",
    "evaluation_policy_sha256",
    "cohort_binding_contract_sha256",
    "candidate_manifest_sha256_values",
    "candidate_artifact_sha256_values",
    "trusted_source_verifier_result_sha256_values",
    "trusted_settlement_verifier_result_sha256_values",
    "trusted_input_bindings_sha256",
    "fit_period_utc",
    "issue_time_partition_membership_sha256",
    "purge_result_sha256",
    "local_candidate_issue_inventory_sha256",
    "local_candidate_inventory_result_sha256",
    "candidate_inventory_verifier_code_sha256",
    "complete_candidate_issue_inventory_sha256",
    "split_purge_verifier_result_sha256",
    "local_candidate_inventory_result_status",
    "split_purge_result_status",
}


class WeatherImputerError(ValueError):
    """Stable failure from the v3 train-only weather imputer."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _active_training_pins() -> dict[str, str]:
    try:
        feature_raw = contracts.COMBINED_FEATURE_CONTRACT_PATH.read_bytes()
        policy_raw = EVALUATION_POLICY_PATH.read_bytes()
        cohort_raw = COHORT_BINDING_PATH.read_bytes()
        feature = json.loads(
            feature_raw.decode("utf-8"), object_pairs_hook=contracts._unique_object,
        )
        policy = json.loads(
            policy_raw.decode("utf-8"), object_pairs_hook=contracts._unique_object,
        )
        cohort = json.loads(
            cohort_raw.decode("utf-8"), object_pairs_hook=contracts._unique_object,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise WeatherImputerError("weather_imputer_policy_or_cohort_unreadable") from error
    feature_hash = hashlib.sha256(feature_raw).hexdigest()
    policy_hash = hashlib.sha256(policy_raw).hexdigest()
    cohort_hash = hashlib.sha256(cohort_raw).hexdigest()
    if (
        not isinstance(feature, dict)
        or not isinstance(policy, dict)
        or not isinstance(cohort, dict)
    ):
        raise WeatherImputerError("weather_imputer_policy_or_cohort_shape_invalid")
    policy_verifiers = policy.get("trusted_verifiers")
    cohort_verifiers = cohort.get("trusted_verifiers")
    authorization = cohort.get("authorization")
    cohort_contracts = cohort.get("contracts")
    training_gate = cohort.get("training_gate")
    split = policy.get("split")
    cutoffs = split.get("cutoffs_utc") if isinstance(split, dict) else None
    if not isinstance(cutoffs, dict):
        raise WeatherImputerError("weather_imputer_split_cutoffs_invalid")
    minimum_issue_groups = split.get("minimum_issue_groups_per_partition")
    if (
        not isinstance(minimum_issue_groups, int)
        or isinstance(minimum_issue_groups, bool)
        or minimum_issue_groups < 1
    ):
        raise WeatherImputerError("weather_imputer_split_support_rule_invalid")
    train_start = cutoffs.get("train_start_utc")
    train_end = cutoffs.get("train_end_exclusive_utc")
    required_cutoff_names = (
        "train_start_utc", "train_end_exclusive_utc", "calibration_start_utc",
        "validation_start_utc", "test_start_utc", "test_end_exclusive_utc",
    )
    if not all(isinstance(cutoffs.get(name), str) for name in required_cutoff_names):
        raise WeatherImputerError("weather_imputer_split_cutoffs_not_frozen")
    if (
        not isinstance(policy_verifiers, dict)
        or not isinstance(cohort_verifiers, dict)
        or not isinstance(authorization, dict)
        or not isinstance(cohort_contracts, dict)
        or not isinstance(training_gate, dict)
        or feature.get("contract_id") != contracts.COMBINED_FEATURE_CONTRACT_ID
        or feature.get("status") != "approved"
        or feature_hash != contracts.COMBINED_FEATURE_CONTRACT_SHA256
        or policy.get("policy_id") != "operational_wildfire_evaluation_policy_v3"
        or policy.get("policy_status") != "approved_active"
        or policy.get("training_allowed") is not True
        or policy.get("feature_contract_id") != contracts.COMBINED_FEATURE_CONTRACT_ID
        or policy.get("feature_contract_sha256") != contracts.COMBINED_FEATURE_CONTRACT_SHA256
        or policy_verifiers.get("pin_authority_contract_id")
        != "wildfire_combined_v3_candidate_label_cohort_binding_v1"
        or cohort.get("contract_id") != "wildfire_combined_v3_candidate_label_cohort_binding_v1"
        or cohort.get("status") != "approved_active"
        or authorization.get("training_allowed") is not True
        or training_gate.get("trainer_integration_status")
        != "implemented_and_reviewed"
        or cohort_contracts.get("feature_contract_id")
        != contracts.COMBINED_FEATURE_CONTRACT_ID
        or cohort_contracts.get("feature_contract_sha256")
        != contracts.COMBINED_FEATURE_CONTRACT_SHA256
    ):
        raise WeatherImputerError("weather_imputer_training_policy_not_active")
    verifiers = cohort_verifiers
    for key in (
        "source_asof_and_completeness_verifier", "settled_label_verifier",
        "candidate_issue_inventory_verifier",
        "chronological_split_and_target_purge_verifier",
    ):
        record = verifiers.get(key, {})
        if (
            not isinstance(record, dict)
            or not isinstance(record.get("verifier_id"), str)
            or not record.get("verifier_id")
            or not _is_sha256(record.get("code_sha256"))
            or not isinstance(record.get("code_path"), str)
            or not record.get("code_path")
            or record.get("activation") != "approved_active"
        ):
            raise WeatherImputerError("weather_imputer_trusted_verifier_not_active")
        verifier_path = Path(record["code_path"])
        if verifier_path.is_absolute() or ".." in verifier_path.parts:
            raise WeatherImputerError("weather_imputer_trusted_verifier_path_invalid")
        verifier_file = (ROOT / verifier_path).resolve(strict=True)
        if not verifier_file.is_relative_to(ROOT.resolve(strict=True)) or not verifier_file.is_file():
            raise WeatherImputerError("weather_imputer_trusted_verifier_path_invalid")
        if hashlib.sha256(verifier_file.read_bytes()).hexdigest() != record["code_sha256"]:
            raise WeatherImputerError("weather_imputer_trusted_verifier_code_hash_mismatch")
    return {
        "evaluation_policy_sha256": policy_hash,
        "cohort_binding_contract_sha256": cohort_hash,
        "feature_contract_sha256": feature_hash,
        "train_start_utc": train_start,
        "train_end_exclusive_utc": train_end,
        "calibration_start_utc": cutoffs["calibration_start_utc"],
        "validation_start_utc": cutoffs["validation_start_utc"],
        "test_start_utc": cutoffs["test_start_utc"],
        "test_end_exclusive_utc": cutoffs["test_end_exclusive_utc"],
        "minimum_issue_groups_per_partition": minimum_issue_groups,
        "chronological_split_and_target_purge_verifier_code_sha256": (
            cohort_verifiers["chronological_split_and_target_purge_verifier"]["code_sha256"]
        ),
        "candidate_issue_inventory_verifier_code_sha256": (
            cohort_verifiers["candidate_issue_inventory_verifier"]["code_sha256"]
        ),
    }


def _is_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _is_sorted_sha256_values(value: Any) -> bool:
    return (
        isinstance(value, list)
        and bool(value)
        and all(_is_sha256(item) for item in value)
        and value == sorted(set(value))
    )


def _canonical_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise WeatherImputerError("weather_imputer_payload_not_canonical") from error


def _digest(domain: bytes, value: Any) -> str:
    return hashlib.sha256(domain + _canonical_bytes(value)).hexdigest()


def _verified_split_purge_result(
    evidence: Any, active_pins: Mapping[str, Any],
) -> dict[str, Any]:
    if not isinstance(evidence, Mapping):
        raise WeatherImputerError("weather_imputer_split_purge_inventory_missing")
    supplied_groups = evidence.get("candidate_issue_groups")
    cutoffs = evidence.get("split_cutoffs_utc")
    previous_dont_write_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        from wildfire_combined_v3_candidate_inventory import (
            INVENTORY_DOMAIN as CANDIDATE_INVENTORY_DOMAIN,
            RESULT_DOMAIN as CANDIDATE_INVENTORY_RESULT_DOMAIN,
            VERIFIER_ID as CANDIDATE_INVENTORY_VERIFIER_ID,
            scan_local_candidate_inventory,
        )
        local_inventory = scan_local_candidate_inventory()
    except Exception as error:
        raise WeatherImputerError("weather_imputer_candidate_inventory_unavailable") from error
    finally:
        sys.dont_write_bytecode = previous_dont_write_bytecode
    claimed_inventory_hash = local_inventory.get("result_sha256")
    inventory_payload = dict(local_inventory)
    inventory_payload.pop("result_sha256", None)
    expected_inventory_hash = hashlib.sha256(
        CANDIDATE_INVENTORY_RESULT_DOMAIN + _canonical_bytes(inventory_payload)
    ).hexdigest()
    local_groups = local_inventory.get("candidate_issue_groups")
    if not isinstance(local_groups, list):
        raise WeatherImputerError("weather_imputer_candidate_inventory_groups_invalid")
    try:
        recomputed_local_inventory_hash = hashlib.sha256(
            CANDIDATE_INVENTORY_DOMAIN + _canonical_bytes(local_groups)
        ).hexdigest()
    except (TypeError, ValueError) as error:
        raise WeatherImputerError("weather_imputer_candidate_inventory_groups_invalid") from error
    candidate_manifest_hashes = [
        group.get("candidate_manifest_sha256")
        for group in local_groups if isinstance(group, Mapping)
    ]
    candidate_artifact_hashes = [
        group.get("candidate_artifact_sha256")
        for group in local_groups if isinstance(group, Mapping)
    ]
    row_counts = [
        group.get("row_count") for group in local_groups if isinstance(group, Mapping)
    ]
    manifest_bytes = [
        group.get("manifest_bytes") for group in local_groups if isinstance(group, Mapping)
    ]
    artifact_bytes = [
        group.get("artifact_bytes") for group in local_groups if isinstance(group, Mapping)
    ]
    group_fields_valid = all(
        isinstance(group, Mapping)
        and all(isinstance(group.get(key), str) and group.get(key) for key in (
            "candidate_id", "issue_time_utc", "feature_snapshot_id", "source_vintage_id",
            "target_start_utc", "target_end_exclusive_utc",
        ))
        and _is_sha256(group.get("candidate_manifest_sha256"))
        and _is_sha256(group.get("candidate_artifact_sha256"))
        and type(group.get("row_count")) is int and group["row_count"] > 0
        and type(group.get("manifest_bytes")) is int and group["manifest_bytes"] > 0
        and type(group.get("artifact_bytes")) is int and group["artifact_bytes"] > 0
        for group in local_groups
    )
    if (
        local_inventory.get("status") != "computed"
        or local_inventory.get("verifier_id") != CANDIDATE_INVENTORY_VERIFIER_ID
        or local_inventory.get("verifier_code_sha256")
        != active_pins["candidate_issue_inventory_verifier_code_sha256"]
        or local_inventory.get("candidate_root")
        != "data/wildfire_refresh/operational_candidates_v3"
        or local_inventory.get("complete_local_root_scan") is not True
        or local_inventory.get("manifest_authentication")
        != "unsigned_local_self_consistency_only"
        or local_inventory.get("source_evidence_reverified") is not False
        or local_inventory.get("writes_performed") is not False
        or local_inventory.get("provider_requests_performed") is not False
        or local_inventory.get("network_requests_performed") is not False
        or local_inventory.get("training_invoked") is not False
        or local_inventory.get("scoring_invoked") is not False
        or not _is_sha256(local_inventory.get("candidate_issue_inventory_sha256"))
        or recomputed_local_inventory_hash
        != local_inventory.get("candidate_issue_inventory_sha256")
        or not _is_sha256(claimed_inventory_hash)
        or claimed_inventory_hash != expected_inventory_hash
        or not group_fields_valid
        or type(local_inventory.get("candidate_bundle_count")) is not int
        or type(local_inventory.get("candidate_row_count")) is not int
        or type(local_inventory.get("candidate_rows_verified")) is not int
        or type(local_inventory.get("candidate_artifact_bytes_verified")) is not int
        or type(local_inventory.get("manifest_bytes_read")) is not int
        or len(candidate_manifest_hashes) != len(local_groups)
        or len(candidate_artifact_hashes) != len(local_groups)
        or len(row_counts) != len(local_groups)
        or len(manifest_bytes) != len(local_groups)
        or len(artifact_bytes) != len(local_groups)
        or local_inventory.get("candidate_bundle_count") != len(local_groups)
        or local_inventory.get("candidate_row_count") != sum(row_counts)
        or local_inventory.get("candidate_rows_verified") != sum(row_counts)
        or local_inventory.get("candidate_artifact_bytes_verified") != sum(artifact_bytes)
        or local_inventory.get("manifest_bytes_read") != sum(manifest_bytes)
        or local_inventory.get("candidate_manifest_sha256_values")
        != sorted(candidate_manifest_hashes)
        or local_inventory.get("candidate_artifact_sha256_values")
        != sorted(candidate_artifact_hashes)
    ):
        raise WeatherImputerError("weather_imputer_candidate_inventory_receipt_invalid")

    def inventory_projection(groups: Any) -> list[dict[str, Any]]:
        if not isinstance(groups, (list, tuple)):
            raise WeatherImputerError("weather_imputer_split_purge_inventory_missing")
        fields = (
            "issue_time_utc", "feature_snapshot_id", "source_vintage_id",
            "candidate_manifest_sha256", "candidate_artifact_sha256",
            "target_start_utc", "target_end_exclusive_utc",
        )
        projected: list[dict[str, Any]] = []
        for group in groups:
            if not isinstance(group, Mapping) or any(field not in group for field in fields):
                raise WeatherImputerError("weather_imputer_split_purge_inventory_invalid")
            item = {field: group[field] for field in fields}
            if any(not isinstance(value, str) for value in item.values()):
                raise WeatherImputerError("weather_imputer_split_purge_inventory_invalid")
            projected.append(item)
        return sorted(projected, key=lambda item: item["issue_time_utc"])

    if inventory_projection(supplied_groups) != inventory_projection(
        local_inventory["candidate_issue_groups"]
    ):
        raise WeatherImputerError("weather_imputer_split_inventory_local_binding_mismatch")
    groups = local_inventory["candidate_issue_groups"]
    try:
        result = verify_issue_time_split(
            groups,
            cutoffs,
            minimum_issue_groups_per_partition=(
                active_pins["minimum_issue_groups_per_partition"]
            ),
            evaluation_policy_sha256=active_pins["evaluation_policy_sha256"],
            cohort_binding_contract_sha256=active_pins[
                "cohort_binding_contract_sha256"
            ],
        )
    except SplitPurgeError as error:
        raise WeatherImputerError(error.code) from error
    expected_cutoffs = {
        key: active_pins[key]
        for key in (
            "train_start_utc", "train_end_exclusive_utc", "calibration_start_utc",
            "validation_start_utc", "test_start_utc", "test_end_exclusive_utc",
        )
    }
    if (
        result["status"] != "computed"
        or result["verifier_id"] != "wildfire_combined_v3_split_purge_verifier"
        or result["verifier_code_sha256"]
        != active_pins["chronological_split_and_target_purge_verifier_code_sha256"]
        or result["split_cutoffs_utc"] != expected_cutoffs
        or result["evaluation_policy_sha256"]
        != active_pins["evaluation_policy_sha256"]
        or result["cohort_binding_contract_sha256"]
        != active_pins["cohort_binding_contract_sha256"]
        or result["feature_contract_id"] != contracts.COMBINED_FEATURE_CONTRACT_ID
        or result["feature_contract_sha256"] != contracts.COMBINED_FEATURE_CONTRACT_SHA256
        or result["writes_performed"] is not False
        or result["provider_requests_performed"] is not False
    ):
        raise WeatherImputerError("weather_imputer_split_purge_result_pin_invalid")
    result["_candidate_inventory_receipt"] = local_inventory
    return result


def _canonical_issue_time(value: Any) -> str:
    try:
        timestamp = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise WeatherImputerError("weather_imputer_issue_time_invalid") from error
    if timestamp.tzinfo is None or timestamp.utcoffset() != pd.Timestamp("1970-01-01T00:00:00Z").utcoffset():
        raise WeatherImputerError("weather_imputer_issue_time_not_utc")
    if timestamp.microsecond or timestamp.nanosecond:
        raise WeatherImputerError("weather_imputer_issue_time_precision_invalid")
    return timestamp.isoformat().replace("+00:00", "Z")


def _label_available_timestamp(value: Any) -> pd.Timestamp:
    try:
        timestamp = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise WeatherImputerError("weather_imputer_label_availability_invalid") from error
    if (
        pd.isna(timestamp)
        or timestamp.tzinfo is None
        or timestamp.utcoffset() != pd.Timedelta(0)
    ):
        raise WeatherImputerError("weather_imputer_label_availability_not_utc")
    return timestamp


def _eligible_labeled_train(
    frame: pd.DataFrame,
    active_pins: Mapping[str, Any],
    split_verification: Mapping[str, Any],
) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise WeatherImputerError("weather_imputer_train_frame_empty_or_invalid")
    missing = REQUIRED_FIT_COLUMNS - set(frame.columns)
    if missing:
        raise WeatherImputerError("weather_imputer_train_columns_missing")
    if (
        not frame["feature_contract_id"].eq(contracts.COMBINED_FEATURE_CONTRACT_ID).all()
        or not frame["feature_contract_sha256"].eq(contracts.COMBINED_FEATURE_CONTRACT_SHA256).all()
        or not frame["cohort_binding_contract_sha256"].eq(
            active_pins["cohort_binding_contract_sha256"]
        ).all()
        or not frame["evaluation_policy_sha256"].eq(
            active_pins["evaluation_policy_sha256"]
        ).all()
    ):
        raise WeatherImputerError("weather_imputer_contract_lineage_mismatch")
    for column in (
        "candidate_manifest_sha256", "candidate_artifact_sha256",
        "source_verifier_result_sha256", "settlement_verifier_result_sha256",
    ):
        if not frame[column].map(_is_sha256).all():
            raise WeatherImputerError("weather_imputer_trusted_input_hash_invalid")
    if (
        not frame["source_verifier_result_status"].eq("verified").all()
        or not frame["settlement_verifier_result_status"].eq("verified").all()
    ):
        raise WeatherImputerError("weather_imputer_trusted_input_not_verified")
    if (
        not frame["split_purge_result_status"].eq("computed").all()
        or not frame["issue_time_partition_membership_sha256"].eq(
            split_verification["issue_time_partition_membership_sha256"]
        ).all()
        or not frame["purge_result_sha256"].eq(
            split_verification["purge_result_sha256"]
        ).all()
        or not frame["split_purge_verifier_result_sha256"].eq(
            split_verification["result_sha256"]
        ).all()
    ):
        raise WeatherImputerError("weather_imputer_split_or_purge_evidence_invalid")
    if not frame["partition"].eq("train").all():
        raise WeatherImputerError("weather_imputer_fit_partition_not_train_only")
    assignment_by_issue = {
        assignment["issue_time_utc"]: assignment
        for assignment in split_verification["assignments"]
    }
    inventory_by_issue = {
        item["issue_time_utc"]: item
        for item in split_verification["candidate_issue_inventory"]
    }
    local_inventory_by_issue = {
        item["issue_time_utc"]: item
        for item in split_verification["_candidate_inventory_receipt"][
            "candidate_issue_groups"
        ]
    }
    for row in frame.loc[:, [
        "issue_time_utc", "source_vintage_id", "feature_snapshot_id", "partition",
        "candidate_manifest_sha256", "candidate_artifact_sha256",
    ]].itertuples(
        index=False,
    ):
        issue_time = _canonical_issue_time(row.issue_time_utc)
        assignment = assignment_by_issue.get(issue_time)
        inventory_item = inventory_by_issue.get(issue_time)
        local_inventory_item = local_inventory_by_issue.get(issue_time)
        if (
            assignment is None
            or inventory_item is None
            or local_inventory_item is None
            or local_inventory_item["source_vintage_id"] != row.source_vintage_id
            or assignment["feature_snapshot_id"] != row.feature_snapshot_id
            or assignment["partition"] != row.partition
            or inventory_item["candidate_manifest_sha256"]
            != row.candidate_manifest_sha256
            or inventory_item["candidate_artifact_sha256"]
            != row.candidate_artifact_sha256
        ):
            raise WeatherImputerError("weather_imputer_train_split_assignment_mismatch")
    if not frame["label_status"].isin({"positive_settled", "negative_settled"}).all():
        raise WeatherImputerError("weather_imputer_unsettled_train_labels")
    train_label_cutoff = pd.Timestamp(active_pins["train_end_exclusive_utc"])
    label_available = frame["label_available_at_utc"].map(_label_available_timestamp)
    if label_available.gt(train_label_cutoff).any():
        raise WeatherImputerError("weather_imputer_train_label_not_available_at_cutoff")
    labels = pd.to_numeric(frame["label_detection_any"], errors="coerce")
    if labels.isna().any() or not labels.isin({0, 1}).all():
        raise WeatherImputerError("weather_imputer_settled_label_invalid")
    expected = frame["label_status"].map({"positive_settled": 1, "negative_settled": 0})
    if not labels.eq(expected).all():
        raise WeatherImputerError("weather_imputer_label_status_value_mismatch")
    if not frame["source_asof_status"].eq("verified").all():
        raise WeatherImputerError("weather_imputer_source_asof_unverified")
    if not frame["fire_source_status"].eq("verified_complete").all():
        raise WeatherImputerError("weather_imputer_fire_history_incomplete")
    if not frame["is_synthetic"].map(
        lambda value: isinstance(value, (bool, np.bool_)) and not bool(value)
    ).all():
        raise WeatherImputerError("weather_imputer_synthetic_train_rows_forbidden")
    predictor_values = frame.loc[:, list(PREDICTORS)].to_numpy(
        dtype="float64", na_value=np.nan,
    )
    imputable_indexes = {PREDICTORS.index(name) for name in IMPUTABLE_FEATURES}
    for index, row in enumerate(frame.itertuples(index=False)):
        issue_time = pd.Timestamp(_canonical_issue_time(row.issue_time_utc))
        try:
            target_start = pd.Timestamp(row.target_start_utc)
            target_end = pd.Timestamp(row.target_end_exclusive_utc)
        except (TypeError, ValueError, OverflowError) as error:
            raise WeatherImputerError("weather_imputer_target_window_invalid") from error
        if (
            target_start.tzinfo is None or target_end.tzinfo is None
            or target_start.utcoffset() != pd.Timedelta(0)
            or target_end.utcoffset() != pd.Timedelta(0)
            or target_start != issue_time
            or target_end != issue_time + pd.Timedelta(hours=24)
            or target_end > pd.Timestamp(active_pins["train_end_exclusive_utc"])
        ):
            raise WeatherImputerError("weather_imputer_target_window_purge_invalid")
        missing_features = getattr(row, "missing_features")
        if not isinstance(missing_features, (list, tuple)):
            raise WeatherImputerError("weather_imputer_candidate_missing_features_invalid")
        missing = set(missing_features)
        actual_missing = {
            name for name, value in zip(PREDICTORS, predictor_values[index])
            if not math.isfinite(float(value))
        }
        if actual_missing != missing:
            raise WeatherImputerError("weather_imputer_candidate_missing_features_mismatch")
        if not missing:
            if getattr(row, "data_status") != "ready" or getattr(row, "reason_code") is not None:
                raise WeatherImputerError("weather_imputer_candidate_status_mismatch")
            continue
        if (
            getattr(row, "data_status") != "insufficient_data"
            or getattr(row, "reason_code") != "v3_weather_7d_gap_train_imputable"
            or not missing.issubset(IMPUTABLE_FEATURES)
            or any(PREDICTORS.index(name) not in imputable_indexes for name in missing)
        ):
            raise WeatherImputerError("weather_imputer_train_row_not_model_eligible")
        coverage = getattr(row, "weather_variable_coverage_7d")
        try:
            eligible_coverage = isinstance(coverage, dict) and all(
                90.0 <= float(coverage[IMPUTABLE_FEATURES[name]["source_variable"]]) < 100.0
                for name in missing
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            eligible_coverage = False
        if not eligible_coverage:
            raise WeatherImputerError("weather_imputer_train_gap_coverage_invalid")
    keys: list[dict[str, str]] = []
    for row in frame.loc[:, list(ROW_KEY_FIELDS)].itertuples(index=False, name=None):
        grid_id, issue_time, source_vintage_id, snapshot_id = row
        if not all(
            isinstance(value, str) and value.strip()
            for value in (grid_id, source_vintage_id, snapshot_id)
        ):
            raise WeatherImputerError("weather_imputer_row_key_invalid")
        keys.append({
            "grid_id": grid_id,
            "issue_time_utc": _canonical_issue_time(issue_time),
            "source_vintage_id": source_vintage_id,
            "feature_snapshot_id": snapshot_id,
        })
    train_start = pd.Timestamp(active_pins["train_start_utc"])
    train_end = pd.Timestamp(active_pins["train_end_exclusive_utc"])
    if (
        train_start.tzinfo is None or train_end.tzinfo is None
        or train_start.utcoffset() != pd.Timedelta(0)
        or train_end.utcoffset() != pd.Timedelta(0)
        or train_start >= train_end
        or any(
            not train_start <= pd.Timestamp(item["issue_time_utc"]) < train_end
            for item in keys
        )
    ):
        raise WeatherImputerError("weather_imputer_train_issue_time_outside_frozen_period")
    if len({(item["grid_id"], item["issue_time_utc"], item["source_vintage_id"], item["feature_snapshot_id"]) for item in keys}) != len(keys):
        raise WeatherImputerError("weather_imputer_train_row_key_duplicate")
    snapshot_by_issue: dict[str, set[str]] = {}
    vintage_by_issue: dict[str, set[str]] = {}
    for item in keys:
        snapshot_by_issue.setdefault(item["issue_time_utc"], set()).add(
            item["feature_snapshot_id"]
        )
        vintage_by_issue.setdefault(item["issue_time_utc"], set()).add(
            item["source_vintage_id"]
        )
    if any(len(values) != 1 for values in snapshot_by_issue.values()) or any(
        len(values) != 1 for values in vintage_by_issue.values()
    ):
        raise WeatherImputerError("weather_imputer_issue_cohort_identity_invalid")
    return frame.copy(deep=True)


def fit_weather_7d_imputer(
    train_frame: pd.DataFrame,
    *,
    split_purge_evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Fit only from verified, settled, chronological train rows.

    Per-feature support failures are recorded and remain unavailable at apply
    time. Rainfall uses positive complete-train observations, never a learned
    zero, so an unknown total cannot silently become "no rain".
    """
    active_pins = _active_training_pins()
    split_verification = _verified_split_purge_result(
        split_purge_evidence, active_pins,
    )
    train = _eligible_labeled_train(train_frame, active_pins, split_verification)
    row_keys_in_order = [
        {
            "grid_id": str(row.grid_id),
            "issue_time_utc": _canonical_issue_time(row.issue_time_utc),
            "source_vintage_id": str(row.source_vintage_id),
            "feature_snapshot_id": str(row.feature_snapshot_id),
        }
        for row in train.loc[:, list(ROW_KEY_FIELDS)].itertuples(index=False)
    ]
    row_keys = sorted(row_keys_in_order, key=lambda item: (
        item["issue_time_utc"], item["grid_id"], item["source_vintage_id"],
        item["feature_snapshot_id"],
    ))
    trusted_input_bindings = []
    for row in train.itertuples(index=False):
        trusted_input_bindings.append({
            "grid_id": str(row.grid_id),
            "issue_time_utc": _canonical_issue_time(row.issue_time_utc),
            "source_vintage_id": str(row.source_vintage_id),
            "feature_snapshot_id": str(row.feature_snapshot_id),
            "candidate_manifest_sha256": str(row.candidate_manifest_sha256),
            "candidate_artifact_sha256": str(row.candidate_artifact_sha256),
            "source_verifier_result_sha256": str(row.source_verifier_result_sha256),
            "settlement_verifier_result_sha256": str(row.settlement_verifier_result_sha256),
            "label_available_at_utc": _label_available_timestamp(
                row.label_available_at_utc
            ).isoformat().replace("+00:00", "Z"),
            "issue_time_partition_membership_sha256": str(
                row.issue_time_partition_membership_sha256
            ),
            "purge_result_sha256": str(row.purge_result_sha256),
            "split_purge_verifier_result_sha256": str(
                row.split_purge_verifier_result_sha256
            ),
        })
    trusted_input_bindings.sort(key=lambda item: (
        item["issue_time_utc"], item["grid_id"], item["source_vintage_id"],
        item["feature_snapshot_id"],
    ))
    try:
        values = train.loc[:, list(IMPUTABLE_FEATURES)].to_numpy(
            dtype="float64", na_value=np.nan,
        )
    except (TypeError, ValueError, OverflowError) as error:
        raise WeatherImputerError("weather_imputer_train_predictors_invalid") from error
    non_imputable_columns = [name for name in PREDICTORS if name not in IMPUTABLE_FEATURES]
    if not np.isfinite(train.loc[:, non_imputable_columns].to_numpy(
        dtype="float64", na_value=np.nan,
    )).all():
        raise WeatherImputerError("weather_imputer_non_weather_train_predictor_incomplete")

    statistics: dict[str, dict[str, Any]] = {}
    unsupported: dict[str, str] = {}
    for feature, configuration in IMPUTABLE_FEATURES.items():
        series = pd.to_numeric(train[feature], errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan,
        )
        eligible = np.isfinite(series)
        if configuration["source_variable"] == "precipitation_mm":
            eligible &= series > 0.0
        support = int(np.count_nonzero(eligible))
        supported_issue_times = {
            _canonical_issue_time(value)
            for value, include in zip(train["issue_time_utc"], eligible)
            if bool(include)
        }
        if support < MIN_FIT_ROWS or len(supported_issue_times) < MIN_FIT_ISSUE_TIMES:
            unsupported[feature] = "insufficient_complete_train_support"
            continue
        statistic = float(np.median(series[eligible]))
        if not math.isfinite(statistic) or (
            configuration["source_variable"] == "precipitation_mm" and statistic <= 0.0
        ):
            unsupported[feature] = "train_statistic_not_permitted"
            continue
        # Preserve key/value row alignment before canonical sorting for each
        # per-feature support digest.
        original_keys = [
            {
                "grid_id": str(row.grid_id),
                "issue_time_utc": _canonical_issue_time(row.issue_time_utc),
                "source_vintage_id": str(row.source_vintage_id),
                "feature_snapshot_id": str(row.feature_snapshot_id),
            }
            for row in train.loc[:, list(ROW_KEY_FIELDS)].itertuples(index=False)
        ]
        contributing_keys = sorted(
            [key for key, include in zip(original_keys, eligible) if bool(include)],
            key=lambda item: (
                item["issue_time_utc"], item["grid_id"], item["source_vintage_id"],
                item["feature_snapshot_id"],
            ),
        )
        statistics[feature] = {
            "strategy": configuration["strategy"],
            "value": statistic,
            "support_rows": support,
            "support_issue_times": len(supported_issue_times),
            "fit_row_keys_sha256": _digest(FIT_DOMAIN, contributing_keys),
        }
    if not statistics:
        raise WeatherImputerError("weather_imputer_no_feature_has_minimum_support")

    artifact: dict[str, Any] = {
        "schema_version": 1,
        "artifact_kind": "wildfire_v3_train_only_weather_7d_imputer",
        "feature_contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
        "feature_contract_sha256": contracts.COMBINED_FEATURE_CONTRACT_SHA256,
        **active_pins,
        "trusted_source_verifier_result_sha256_values": sorted(
            set(train["source_verifier_result_sha256"].astype(str))
        ),
        "trusted_settlement_verifier_result_sha256_values": sorted(
            set(train["settlement_verifier_result_sha256"].astype(str))
        ),
        "issue_time_partition_membership_sha256": str(
            split_verification["issue_time_partition_membership_sha256"]
        ),
        "purge_result_sha256": split_verification["purge_result_sha256"],
        "complete_candidate_issue_inventory_sha256": split_verification[
            "complete_candidate_issue_inventory_sha256"
        ],
        "local_candidate_issue_inventory_sha256": split_verification[
            "_candidate_inventory_receipt"
        ]["candidate_issue_inventory_sha256"],
        "local_candidate_inventory_result_sha256": split_verification[
            "_candidate_inventory_receipt"
        ]["result_sha256"],
        "candidate_inventory_verifier_code_sha256": split_verification[
            "_candidate_inventory_receipt"
        ]["verifier_code_sha256"],
        "local_candidate_inventory_result_status": "computed",
        "split_purge_verifier_result_sha256": split_verification["result_sha256"],
        "split_purge_result_status": "computed",
        "candidate_manifest_sha256_values": sorted(
            set(train["candidate_manifest_sha256"].astype(str))
        ),
        "candidate_artifact_sha256_values": sorted(
            set(train["candidate_artifact_sha256"].astype(str))
        ),
        "fit_partition": "train",
        "fit_period_utc": {
            "start_inclusive": active_pins["train_start_utc"],
            "end_exclusive": active_pins["train_end_exclusive_utc"],
        },
        "fit_row_key_fields": list(ROW_KEY_FIELDS),
        "fit_row_keys_sha256": _digest(FIT_DOMAIN, row_keys),
        "trusted_input_bindings_sha256": _digest(FIT_DOMAIN, trusted_input_bindings),
        "fit_row_count": len(row_keys),
        "fit_issue_time_count": len({item["issue_time_utc"] for item in row_keys}),
        "minimum_support": {
            "rows_per_feature": MIN_FIT_ROWS,
            "issue_times_per_feature": MIN_FIT_ISSUE_TIMES,
        },
        "statistics_by_feature": statistics,
        "unsupported_features": unsupported,
        "training_row_order_sha256": _digest(FIT_DOMAIN, row_keys_in_order),
        "imputer_code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "fit_boundary": (
            "fit only after trusted source/label verification and issue-time partitioning; "
            "never use calibration, validation, test, or scoring rows"
        ),
        "precipitation_missingness_rule": (
            "positive complete-train median only; never impute a missing 7-day total with zero"
        ),
    }
    artifact["artifact_sha256"] = _digest(ARTIFACT_DOMAIN, artifact)
    return artifact


def _validate_fitted_artifact(artifact: Any) -> dict[str, Any]:
    if not isinstance(artifact, dict):
        raise WeatherImputerError("weather_imputer_artifact_invalid")
    copy = dict(artifact)
    claimed_hash = copy.pop("artifact_sha256", None)
    active_pins = _active_training_pins()
    if not REQUIRED_ARTIFACT_PIN_FIELDS.issubset(artifact):
        raise WeatherImputerError("weather_imputer_artifact_required_pin_missing")
    try:
        current_imputer_code_sha256 = hashlib.sha256(
            Path(__file__).read_bytes()
        ).hexdigest()
    except OSError as error:
        raise WeatherImputerError("weather_imputer_code_unavailable") from error
    if (
        artifact.get("schema_version") != 1
        or artifact.get("artifact_kind") != "wildfire_v3_train_only_weather_7d_imputer"
        or artifact.get("feature_contract_id") != contracts.COMBINED_FEATURE_CONTRACT_ID
        or artifact.get("feature_contract_sha256") != contracts.COMBINED_FEATURE_CONTRACT_SHA256
        or artifact.get("evaluation_policy_sha256") != active_pins["evaluation_policy_sha256"]
        or artifact.get("cohort_binding_contract_sha256") != active_pins["cohort_binding_contract_sha256"]
        or artifact.get("feature_contract_sha256") != active_pins["feature_contract_sha256"]
        or artifact.get("imputer_code_sha256") != current_imputer_code_sha256
        or artifact.get("fit_partition") != "train"
        or not _is_sha256(artifact.get("fit_row_keys_sha256"))
        or not _is_sha256(artifact.get("trusted_input_bindings_sha256"))
        or not _is_sorted_sha256_values(
            artifact.get("candidate_manifest_sha256_values")
        )
        or not _is_sorted_sha256_values(
            artifact.get("candidate_artifact_sha256_values")
        )
        or not _is_sorted_sha256_values(
            artifact.get("trusted_source_verifier_result_sha256_values")
        )
        or not _is_sorted_sha256_values(
            artifact.get("trusted_settlement_verifier_result_sha256_values")
        )
        or type(artifact.get("fit_row_count")) is not int
        or artifact["fit_row_count"] <= 0
        or type(artifact.get("fit_issue_time_count")) is not int
        or artifact["fit_issue_time_count"] < MIN_FIT_ISSUE_TIMES
        or artifact.get("fit_period_utc") != {
            "start_inclusive": active_pins["train_start_utc"],
            "end_exclusive": active_pins["train_end_exclusive_utc"],
        }
        or artifact.get("split_purge_result_status") != "computed"
        or not _is_sha256(artifact.get("issue_time_partition_membership_sha256"))
        or not _is_sha256(artifact.get("purge_result_sha256"))
        or not _is_sha256(artifact.get("complete_candidate_issue_inventory_sha256"))
        or not _is_sha256(artifact.get("local_candidate_issue_inventory_sha256"))
        or not _is_sha256(artifact.get("local_candidate_inventory_result_sha256"))
        or artifact.get("candidate_inventory_verifier_code_sha256")
        != active_pins["candidate_issue_inventory_verifier_code_sha256"]
        or artifact.get("local_candidate_inventory_result_status") != "computed"
        or not _is_sha256(artifact.get("split_purge_verifier_result_sha256"))
        or not isinstance(claimed_hash, str)
        or claimed_hash != _digest(ARTIFACT_DOMAIN, copy)
        or not _is_sha256(artifact.get("training_row_order_sha256"))
    ):
        raise WeatherImputerError("weather_imputer_artifact_pin_or_hash_invalid")
    stats = artifact.get("statistics_by_feature")
    if (artifact.get("minimum_support") != {
            "rows_per_feature": MIN_FIT_ROWS,
            "issue_times_per_feature": MIN_FIT_ISSUE_TIMES,
        }
            or not isinstance(stats, dict)
            or not stats
            or not set(stats).issubset(IMPUTABLE_FEATURES)):
        raise WeatherImputerError("weather_imputer_statistics_invalid")
    for feature, record in stats.items():
        if (
            not isinstance(record, dict)
            or record.get("strategy") != IMPUTABLE_FEATURES[feature]["strategy"]
            or not isinstance(record.get("value"), (int, float))
            or not math.isfinite(float(record["value"]))
            or (feature == "observed_precipitation_sum_prev7d_mm" and float(record["value"]) <= 0)
            or type(record.get("support_rows")) is not int
            or record["support_rows"] < MIN_FIT_ROWS
            or type(record.get("support_issue_times")) is not int
            or record["support_issue_times"] < MIN_FIT_ISSUE_TIMES
            or not _is_sha256(record.get("fit_row_keys_sha256"))
        ):
            raise WeatherImputerError("weather_imputer_statistic_value_invalid")
    return artifact


def apply_weather_7d_imputer(
    candidate_frame: pd.DataFrame,
    fitted_artifact: dict[str, Any],
    *,
    split_purge_evidence: Mapping[str, Any],
    test_label_evaluation_as_of_utc: str | None = None,
) -> pd.DataFrame:
    """Return a separate model-input frame without mutating candidate records."""
    artifact = _validate_fitted_artifact(fitted_artifact)
    if not isinstance(candidate_frame, pd.DataFrame) or candidate_frame.empty:
        raise WeatherImputerError("weather_imputer_apply_frame_empty_or_invalid")
    required = {
        "partition", "data_status", "reason_code", "missing_features",
        "label_available_at_utc",
        "target_start_utc", "target_end_exclusive_utc",
        "weather_coverage_24h", "weather_coverage_7d",
        "weather_variable_coverage_7d", "source_asof_status",
        "fire_source_status", "is_synthetic", *PREDICTORS,
    }
    required |= {
        "grid_id", "issue_time_utc", "source_vintage_id", "feature_snapshot_id",
        "feature_contract_id", "feature_contract_sha256",
        "candidate_manifest_sha256", "candidate_artifact_sha256",
        "source_verifier_result_status", "source_verifier_result_sha256",
        "settlement_verifier_result_status", "settlement_verifier_result_sha256",
        "cohort_binding_contract_sha256", "evaluation_policy_sha256",
        "split_purge_result_status", "issue_time_partition_membership_sha256",
        "purge_result_sha256", "split_purge_verifier_result_sha256",
    }
    if required - set(candidate_frame.columns):
        raise WeatherImputerError("weather_imputer_apply_columns_missing")
    allowed_partitions = {"train", "calibration", "validation", "test", "scoring"}
    if not candidate_frame["partition"].isin(allowed_partitions).all():
        raise WeatherImputerError("weather_imputer_apply_partition_invalid")
    active_pins = _active_training_pins()
    split_verification = _verified_split_purge_result(
        split_purge_evidence, active_pins,
    )
    if (
        not candidate_frame["feature_contract_id"].eq(contracts.COMBINED_FEATURE_CONTRACT_ID).all()
        or not candidate_frame["feature_contract_sha256"].eq(contracts.COMBINED_FEATURE_CONTRACT_SHA256).all()
        or not candidate_frame["cohort_binding_contract_sha256"].eq(
            active_pins["cohort_binding_contract_sha256"]
        ).all()
        or not candidate_frame["evaluation_policy_sha256"].eq(
            active_pins["evaluation_policy_sha256"]
        ).all()
        or not candidate_frame["source_verifier_result_status"].eq("verified").all()
        or not candidate_frame["source_verifier_result_sha256"].map(_is_sha256).all()
        or not candidate_frame["candidate_manifest_sha256"].map(_is_sha256).all()
        or not candidate_frame["candidate_artifact_sha256"].map(_is_sha256).all()
    ):
        raise WeatherImputerError("weather_imputer_apply_source_lineage_invalid")
    evaluation_rows = candidate_frame["partition"].ne("scoring")
    if (
        not candidate_frame.loc[evaluation_rows, "settlement_verifier_result_status"].eq("verified").all()
        or not candidate_frame.loc[evaluation_rows, "settlement_verifier_result_sha256"].map(_is_sha256).all()
    ):
        raise WeatherImputerError("weather_imputer_apply_settlement_lineage_invalid")
    if (
        not candidate_frame.loc[evaluation_rows, "split_purge_result_status"].eq("computed").all()
        or not candidate_frame.loc[
            evaluation_rows, "issue_time_partition_membership_sha256"
        ].eq(split_verification["issue_time_partition_membership_sha256"]).all()
        or not candidate_frame.loc[evaluation_rows, "purge_result_sha256"].eq(
            split_verification["purge_result_sha256"]
        ).all()
        or not candidate_frame.loc[
            evaluation_rows, "split_purge_verifier_result_sha256"
        ].eq(split_verification["result_sha256"]).all()
        or split_verification["issue_time_partition_membership_sha256"]
        != artifact["issue_time_partition_membership_sha256"]
        or split_verification["purge_result_sha256"] != artifact["purge_result_sha256"]
        or split_verification["complete_candidate_issue_inventory_sha256"]
        != artifact["complete_candidate_issue_inventory_sha256"]
        or split_verification["_candidate_inventory_receipt"][
            "candidate_issue_inventory_sha256"
        ] != artifact["local_candidate_issue_inventory_sha256"]
        or split_verification["_candidate_inventory_receipt"][
            "result_sha256"
        ] != artifact["local_candidate_inventory_result_sha256"]
        or split_verification["_candidate_inventory_receipt"][
            "verifier_code_sha256"
        ] != artifact["candidate_inventory_verifier_code_sha256"]
        or split_verification["result_sha256"]
        != artifact["split_purge_verifier_result_sha256"]
    ):
        raise WeatherImputerError("weather_imputer_apply_split_purge_lineage_invalid")
    if not candidate_frame["source_asof_status"].eq("verified").all() or not candidate_frame[
        "is_synthetic"
    ].map(lambda value: isinstance(value, (bool, np.bool_)) and not bool(value)).all():
        raise WeatherImputerError("weather_imputer_apply_source_eligibility_invalid")
    apply_keys = []
    for row in candidate_frame.loc[:, list(ROW_KEY_FIELDS)].itertuples(index=False):
        grid_id, issue_time, source_vintage_id, snapshot_id = row
        if not all(
            isinstance(value, str) and value.strip()
            for value in (grid_id, source_vintage_id, snapshot_id)
        ):
            raise WeatherImputerError("weather_imputer_apply_row_key_invalid")
        apply_keys.append((
            grid_id, _canonical_issue_time(issue_time), source_vintage_id, snapshot_id,
        ))
    if len(set(apply_keys)) != len(apply_keys):
        raise WeatherImputerError("weather_imputer_apply_row_key_duplicate")
    partition_by_issue: dict[str, set[str]] = {}
    snapshot_by_issue: dict[str, set[str]] = {}
    vintage_by_issue: dict[str, set[str]] = {}
    for key, partition in zip(apply_keys, candidate_frame["partition"]):
        issue_time = key[1]
        partition_by_issue.setdefault(issue_time, set()).add(str(partition))
        snapshot_by_issue.setdefault(issue_time, set()).add(key[3])
        vintage_by_issue.setdefault(issue_time, set()).add(key[2])
    if any(len(values) != 1 for values in partition_by_issue.values()) or any(
        len(values) != 1 for values in snapshot_by_issue.values()
    ) or any(len(values) != 1 for values in vintage_by_issue.values()):
        raise WeatherImputerError("weather_imputer_apply_issue_cohort_invalid")
    assignment_by_issue = {
        assignment["issue_time_utc"]: assignment
        for assignment in split_verification["assignments"]
    }
    local_inventory_by_issue = {
        item["issue_time_utc"]: item
        for item in split_verification["_candidate_inventory_receipt"][
            "candidate_issue_groups"
        ]
    }
    inventory_by_issue = {
        item["issue_time_utc"]: item
        for item in split_verification["candidate_issue_inventory"]
    }
    for issue_time, partitions in partition_by_issue.items():
        if next(iter(partitions)) == "scoring":
            continue
        assignment = assignment_by_issue.get(issue_time)
        inventory_item = inventory_by_issue.get(issue_time)
        local_inventory_item = local_inventory_by_issue.get(issue_time)
        issue_rows = candidate_frame.loc[
            candidate_frame["issue_time_utc"].map(_canonical_issue_time).eq(issue_time)
        ]
        if (
            assignment is None
            or assignment["feature_snapshot_id"] != next(iter(snapshot_by_issue[issue_time]))
            or assignment["partition"] != next(iter(partitions))
            or inventory_item is None
            or local_inventory_item is None
            or local_inventory_item["source_vintage_id"]
            != next(iter(vintage_by_issue[issue_time]))
            or not issue_rows["candidate_manifest_sha256"].eq(
                inventory_item["candidate_manifest_sha256"]
            ).all()
            or not issue_rows["candidate_artifact_sha256"].eq(
                inventory_item["candidate_artifact_sha256"]
            ).all()
        ):
            raise WeatherImputerError("weather_imputer_apply_split_assignment_mismatch")
    cutoff_names = (
        "train_start_utc", "train_end_exclusive_utc", "calibration_start_utc",
        "validation_start_utc", "test_start_utc", "test_end_exclusive_utc",
    )
    cutoff_timestamps = {name: pd.Timestamp(active_pins[name]) for name in cutoff_names}
    if any(
        value.tzinfo is None or value.utcoffset() != pd.Timedelta(0)
        for value in cutoff_timestamps.values()
    ):
        raise WeatherImputerError("weather_imputer_apply_cutoff_timezone_invalid")
    label_availability_cutoff_by_partition = {
        "train": cutoff_timestamps["train_end_exclusive_utc"],
        "calibration": cutoff_timestamps["validation_start_utc"],
        "validation": cutoff_timestamps["test_start_utc"],
        "test": None,
        "scoring": None,
    }
    test_rows_present = candidate_frame["partition"].eq("test").any()
    test_evaluation_as_of = None
    if test_rows_present:
        if test_label_evaluation_as_of_utc is None:
            raise WeatherImputerError("weather_imputer_test_evaluation_as_of_missing")
        test_evaluation_as_of = _label_available_timestamp(
            test_label_evaluation_as_of_utc
        )
        if test_evaluation_as_of < cutoff_timestamps["test_end_exclusive_utc"]:
            raise WeatherImputerError("weather_imputer_test_evaluation_as_of_before_test_end")
        label_availability_cutoff_by_partition["test"] = test_evaluation_as_of
    for row in candidate_frame.itertuples(index=False):
        partition = str(row.partition)
        if partition == "scoring":
            continue
        available_at = _label_available_timestamp(row.label_available_at_utc)
        availability_cutoff = label_availability_cutoff_by_partition[partition]
        if availability_cutoff is not None and available_at > availability_cutoff:
            raise WeatherImputerError(
                "weather_imputer_apply_label_not_available_at_partition_cutoff"
            )
    label_evaluation_as_of_by_partition = {
        "train": cutoff_timestamps["train_end_exclusive_utc"],
        "calibration": cutoff_timestamps["validation_start_utc"],
        "validation": cutoff_timestamps["test_start_utc"],
        "test": test_evaluation_as_of,
        "scoring": None,
    }
    for issue_time, partitions in partition_by_issue.items():
        timestamp = pd.Timestamp(issue_time)
        partition = next(iter(partitions))
        allowed_period = {
            "train": cutoff_timestamps["train_start_utc"] <= timestamp < cutoff_timestamps["train_end_exclusive_utc"],
            "calibration": cutoff_timestamps["calibration_start_utc"] <= timestamp < cutoff_timestamps["validation_start_utc"],
            "validation": cutoff_timestamps["validation_start_utc"] <= timestamp < cutoff_timestamps["test_start_utc"],
            "test": cutoff_timestamps["test_start_utc"] <= timestamp < cutoff_timestamps["test_end_exclusive_utc"],
            "scoring": True,
        }[partition]
        if not allowed_period:
            raise WeatherImputerError("weather_imputer_apply_partition_time_mismatch")
    for row in candidate_frame.itertuples(index=False):
        issue_time = pd.Timestamp(_canonical_issue_time(row.issue_time_utc))
        try:
            target_start = pd.Timestamp(row.target_start_utc)
            target_end = pd.Timestamp(row.target_end_exclusive_utc)
        except (TypeError, ValueError, OverflowError) as error:
            raise WeatherImputerError("weather_imputer_apply_target_window_invalid") from error
        partition = str(row.partition)
        partition_end = {
            "train": cutoff_timestamps["train_end_exclusive_utc"],
            "calibration": cutoff_timestamps["validation_start_utc"],
            "validation": cutoff_timestamps["test_start_utc"],
            "test": cutoff_timestamps["test_end_exclusive_utc"],
            "scoring": None,
        }[partition]
        if (
            target_start.tzinfo is None or target_end.tzinfo is None
            or target_start.utcoffset() != pd.Timedelta(0)
            or target_end.utcoffset() != pd.Timedelta(0)
            or target_start != issue_time
            or target_end != issue_time + pd.Timedelta(hours=24)
            or (partition_end is not None and target_end > partition_end)
        ):
            raise WeatherImputerError("weather_imputer_apply_target_window_purge_invalid")
    result = candidate_frame.copy(deep=True)
    result["label_evaluation_as_of_utc"] = [
        (
            label_evaluation_as_of_by_partition[str(partition)]
            .isoformat().replace("+00:00", "Z")
            if label_evaluation_as_of_by_partition[str(partition)] is not None
            else None
        )
        for partition in result["partition"]
    ]
    stats = artifact["statistics_by_feature"]
    data = result.loc[:, list(PREDICTORS)].to_numpy(dtype="float64", na_value=np.nan)
    result["model_data_status"] = "insufficient_data"
    result["model_reason_code"] = "required_predictor_unavailable"
    result["imputed_features"] = [[] for _ in range(len(result))]

    for index, row in enumerate(result.itertuples(index=False)):
        candidate_status = getattr(row, "data_status")
        reason_code = getattr(row, "reason_code")
        missing_features = getattr(row, "missing_features")
        if not isinstance(missing_features, (list, tuple)):
            raise WeatherImputerError("weather_imputer_candidate_missing_features_invalid")
        missing = set(missing_features)
        actual_missing = {
            name for name, value in zip(PREDICTORS, data[index])
            if not math.isfinite(float(value))
        }
        if actual_missing != missing:
            raise WeatherImputerError("weather_imputer_candidate_missing_features_mismatch")
        variable_coverage = getattr(row, "weather_variable_coverage_7d")
        if (
            not isinstance(variable_coverage, dict)
            or set(variable_coverage)
            != {"temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm"}
        ):
            raise WeatherImputerError("weather_imputer_weather_coverage_invalid")
        try:
            coverage_values = {key: float(value) for key, value in variable_coverage.items()}
        except (TypeError, ValueError, OverflowError) as error:
            raise WeatherImputerError("weather_imputer_weather_coverage_invalid") from error
        if (
            any(not math.isfinite(value) or not 0.0 <= value <= 100.0
                for value in coverage_values.values())
            or not math.isclose(
                float(getattr(row, "weather_coverage_7d")),
                min(coverage_values.values()),
            )
        ):
            raise WeatherImputerError("weather_imputer_weather_coverage_mismatch")
        if candidate_status == "ready":
            if missing:
                raise WeatherImputerError("weather_imputer_ready_candidate_missing_features")
            continue
        if candidate_status != "insufficient_data" or not missing:
            raise WeatherImputerError("weather_imputer_candidate_status_mismatch")
        if reason_code != "v3_weather_7d_gap_train_imputable":
            if reason_code not in {
                "v3_fire_history_snapshot_incomplete",
                "v3_required_features_missing_or_below_coverage",
            }:
                raise WeatherImputerError("weather_imputer_candidate_reason_invalid")
            continue
        if not missing.issubset(IMPUTABLE_FEATURES):
            raise WeatherImputerError("weather_imputer_gap_feature_invalid")
        if (
            getattr(row, "source_asof_status") != "verified"
            or getattr(row, "fire_source_status") != "verified_complete"
            or bool(getattr(row, "is_synthetic"))
            or float(getattr(row, "weather_coverage_24h")) < 90.0
        ):
            raise WeatherImputerError("weather_imputer_candidate_eligibility_invalid")
        coverage = getattr(row, "weather_variable_coverage_7d")
        if not isinstance(coverage, dict):
            raise WeatherImputerError("weather_imputer_weather_coverage_invalid")
        filled: list[str] = []
        for feature in sorted(missing):
            source_variable = IMPUTABLE_FEATURES[feature]["source_variable"]
            try:
                variable_coverage = float(coverage[source_variable])
            except (KeyError, TypeError, ValueError, OverflowError) as error:
                raise WeatherImputerError("weather_imputer_weather_coverage_invalid") from error
            if not 90.0 <= variable_coverage < 100.0:
                raise WeatherImputerError("weather_imputer_gap_coverage_outside_contract")
            statistic = stats.get(feature)
            if statistic is None:
                continue
            data[index, PREDICTORS.index(feature)] = float(statistic["value"])
            filled.append(feature)
        result.at[result.index[index], "imputed_features"] = filled

    finite_by_row = np.isfinite(data).all(axis=1)
    for index, ready in enumerate(finite_by_row):
        if ready:
            result.at[result.index[index], "model_data_status"] = "ready"
            result.at[result.index[index], "model_reason_code"] = None
        elif getattr(result.iloc[index], "reason_code") == "v3_weather_7d_gap_train_imputable":
            result.at[result.index[index], "model_reason_code"] = (
                "v3_weather_7d_imputer_support_unavailable"
            )
    result.loc[:, list(PREDICTORS)] = data.astype("float32")
    imputed_counts = {
        feature: int(sum(feature in names for names in result["imputed_features"]))
        for feature in IMPUTABLE_FEATURES
    }
    result.attrs["weather_imputer_lineage"] = {
        "imputer_artifact_sha256": artifact["artifact_sha256"],
        "fit_partition": artifact["fit_partition"],
        "feature_contract_id": artifact["feature_contract_id"],
        "feature_contract_sha256": artifact["feature_contract_sha256"],
        "evaluation_policy_sha256": artifact["evaluation_policy_sha256"],
        "cohort_binding_contract_sha256": artifact["cohort_binding_contract_sha256"],
        "fit_row_keys_sha256": artifact["fit_row_keys_sha256"],
        "trusted_input_bindings_sha256": artifact["trusted_input_bindings_sha256"],
        "imputer_code_sha256": artifact["imputer_code_sha256"],
        "minimum_support": artifact["minimum_support"],
        "statistics_by_feature": artifact["statistics_by_feature"],
        "imputed_row_counts_by_feature": imputed_counts,
        "processed_matrix_sha256": None,
        "persistence_rule": "caller must persist this metadata and hash the separately written model matrix; candidate input remains immutable",
    }
    return result
