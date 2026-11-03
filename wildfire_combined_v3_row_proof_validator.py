"""Diagnostic row-semantics validator for combined-v3 labels and proofs.

This module consumes one bounded issue-time group already read by a caller.
It validates row keys, immutable v1 lineage references, UTC target windows,
state-specific proof coverage, and canonical proof-row hashes. It does not open
files, authenticate provider claims, verify external evidence artifacts, grant
training/score authorization, or call a trainer. Its result is always
``computed_unverified`` and is not the integrity-only receipt emitted by
``wildfire_combined_v3_settled_label_verifier.py``.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import pandas as pd


VERIFIER_ID = "wildfire_combined_v3_row_proof_semantics_validator"
RESULT_DOMAIN = b"wildfire-combined-v3-row-proof-semantics-result-v1\n"
ROW_FRAME_DOMAIN = b"wildfire-combined-v3-row-proof-consumed-frame-v1\n"
CROSSWALK_DOMAIN = b"wildfire-combined-v3-candidate-label-crosswalk-v1\n"
CROSSWALK_RESULT_DOMAIN = b"wildfire-combined-v3-candidate-label-crosswalk-result-v1\n"
CROSSWALK_VALIDATOR_ID = "wildfire_combined_v3_candidate_label_crosswalk_validator"
CANDIDATE_INVENTORY_DOMAIN = b"wildfire-combined-v3-local-candidate-inventory-v1\n"
CANDIDATE_INVENTORY_RESULT_DOMAIN = b"wildfire-combined-v3-candidate-inventory-result-v1\n"
CANDIDATE_INVENTORY_VERIFIER_ID = "wildfire_combined_v3_local_candidate_inventory_reader"
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
UTC_SECOND_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\Z")
KEY_COLUMNS = ("grid_id", "issue_time_utc", "source_vintage_id")
MAX_ROWS_PER_ISSUE = 100_000
MAX_TOTAL_ROWS_PER_ISSUE = 4 * MAX_ROWS_PER_ISSUE
LABEL_STATES = {
    "positive_settled": 1,
    "negative_settled": 0,
    "unknown": None,
}
UTC = timezone.utc
CONTRACT_HASH_ROLES = {"feature", "label", "cohort", "policy"}
RECEIPT_HASH_ROLES = {
    "candidate_inventory", "source_verification", "settled_label_integrity",
    "crosswalk_validation", "split_purge",
}
SOURCE_LABEL_ARTIFACT_ROLES = {
    "settled_labels", "maturity_proof_manifest", "maturity_proofs",
    "opportunity_proofs", "positive_proofs",
}
V3_LABEL_ARTIFACT_ROLES = {
    "candidate_label_crosswalk", "settled_labels", "maturity_proof_manifest",
    "maturity_proofs", "opportunity_proofs", "positive_proofs",
}

LABEL_COLUMNS = (
    *KEY_COLUMNS,
    "target_start_utc", "target_end_exclusive_utc",
    "label_detection_any", "label_status", "label_available_at_utc",
    "label_vintage_id", "candidate_manifest_sha256",
    "candidate_artifact_sha256", "outcome_manifest_sha256",
    "maturity_proof_manifest_sha256", "positive_proof_id",
    "maturity_proof_id", "maturity_proof_sha256", "positive_proof_sha256",
    "opportunity_proof_id", "opportunity_proof_sha256",
)
MATURITY_COLUMNS = (
    *KEY_COLUMNS, "target_start_utc", "target_end_exclusive_utc", "proof_id",
    "provider_maturity_verified", "label_available_at_utc",
    "provider_maturity_evidence_sha256", "outcome_manifest_sha256",
    "proof_artifact_path", "proof_artifact_sha256", "evidence_artifact_path",
    "evidence_artifact_sha256", "proof_sha256",
)
OPPORTUNITY_COLUMNS = (
    *KEY_COLUMNS, "target_start_utc", "target_end_exclusive_utc",
    "proof_id", "outcome_manifest_sha256", "opportunity_complete",
    "proof_artifact_path", "proof_artifact_sha256", "evidence_artifact_path",
    "evidence_artifact_sha256", "proof_sha256",
)
POSITIVE_COLUMNS = (
    *KEY_COLUMNS, "target_start_utc", "target_end_exclusive_utc", "proof_id",
    "outcome_manifest_sha256", "qualifying_observation_count",
    "spatial_checks_verified", "proof_artifact_path", "proof_artifact_sha256",
    "evidence_artifact_path", "evidence_artifact_sha256", "proof_sha256",
)
MATURITY_HASH_FIELDS = tuple(name for name in MATURITY_COLUMNS if name != "proof_sha256")
OPPORTUNITY_HASH_FIELDS = tuple(name for name in OPPORTUNITY_COLUMNS if name != "proof_sha256")
POSITIVE_HASH_FIELDS = tuple(name for name in POSITIVE_COLUMNS if name != "proof_sha256")


class RowProofValidationError(ValueError):
    """Stable, non-sensitive diagnostic from row-level semantic checks."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _is_null(value: Any) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    try:
        result = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return isinstance(result, (bool, np.bool_)) and bool(result)


def _utc(value: Any, field: str, *, nullable: bool = False) -> pd.Timestamp | None:
    if _is_null(value):
        if nullable:
            return None
        raise RowProofValidationError(f"{field}_missing")
    try:
        stamp = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise RowProofValidationError(f"{field}_invalid") from error
    if stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
        raise RowProofValidationError(f"{field}_must_be_explicit_utc")
    return stamp.tz_convert("UTC")


def _canonical_utc_text(value: Any, field: str) -> pd.Timestamp:
    if not isinstance(value, str) or UTC_SECOND_RE.fullmatch(value) is None:
        raise RowProofValidationError(f"{field}_canonical_utc_required")
    stamp = _utc(value, field)
    assert stamp is not None
    if stamp.isoformat().replace("+00:00", "Z") != value:
        raise RowProofValidationError(f"{field}_canonical_utc_required")
    return stamp


def _sha(value: Any, field: str) -> str:
    if not isinstance(value, str) or SHA256_RE.fullmatch(value) is None:
        raise RowProofValidationError(f"{field}_sha256_invalid")
    return value


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RowProofValidationError(f"{field}_invalid")
    return value


def _row_map(
    frame: pd.DataFrame,
    required: tuple[str, ...],
    field: str,
) -> dict[tuple[str, pd.Timestamp, str], dict[str, Any]]:
    if not isinstance(frame, pd.DataFrame):
        raise RowProofValidationError(f"{field}_not_dataframe")
    if not frame.columns.is_unique or any(not isinstance(name, str) for name in frame.columns):
        raise RowProofValidationError(f"{field}_column_names_ambiguous")
    if len(frame) > MAX_ROWS_PER_ISSUE:
        raise RowProofValidationError(f"{field}_issue_row_limit_exceeded")
    missing = set(required).difference(frame.columns)
    if missing:
        raise RowProofValidationError(
            f"{field}_columns_missing:{','.join(sorted(missing))}"
        )
    indexed: dict[tuple[str, pd.Timestamp, str], dict[str, Any]] = {}
    proof_ids: set[str] = set()
    for values in frame.loc[:, list(required)].itertuples(index=False, name=None):
        row = dict(zip(required, values, strict=True))
        key = _key(row, field)
        if key in indexed:
            raise RowProofValidationError(f"{field}_duplicate_key")
        proof_id = row.get("proof_id")
        if "proof_id" in required:
            proof_id = _text(proof_id, f"{field}_proof_id")
            if proof_id in proof_ids:
                raise RowProofValidationError(f"{field}_duplicate_proof_id")
            proof_ids.add(proof_id)
        indexed[key] = row
    return indexed


def _key(row: Mapping[str, Any], field: str) -> tuple[str, pd.Timestamp, str]:
    grid_id = _text(row.get("grid_id"), f"{field}_grid_id")
    issue_time = _utc(row.get("issue_time_utc"), f"{field}_issue_time")
    vintage = _text(row.get("source_vintage_id"), f"{field}_source_vintage_id")
    assert issue_time is not None
    return grid_id, issue_time, vintage


def _canonical_value(value: Any, field: str) -> Any:
    if _is_null(value):
        return None
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise RowProofValidationError(f"{field}_mapping_key_invalid")
        return {
            key: _canonical_value(value[key], f"{field}_{key}")
            for key in sorted(value)
        }
    if isinstance(value, (list, tuple)):
        return [
            _canonical_value(item, f"{field}_item")
            for item in value
        ]
    if isinstance(value, str) and field.endswith("_utc"):
        stamp = _utc(value, f"{field}_timestamp")
        assert stamp is not None
        return stamp.isoformat()
    if isinstance(value, pd.Timestamp):
        stamp = _utc(value, f"{field}_timestamp")
        assert stamp is not None
        return stamp.isoformat()
    if isinstance(value, datetime):
        stamp = _utc(value, f"{field}_timestamp")
        assert stamp is not None
        return stamp.isoformat()
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        if not math.isfinite(float(value)):
            raise RowProofValidationError(f"{field}_nonfinite")
        return float(value)
    if isinstance(value, str):
        return value
    raise RowProofValidationError(f"{field}_type_unsupported")


def _proof_sha256(row: Mapping[str, Any], fields: tuple[str, ...], field: str) -> str:
    payload = {
        name: _canonical_value(row.get(name), f"{field}_{name}")
        for name in fields
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _frame_sha256(frame: pd.DataFrame, field: str) -> str:
    """Hash the exact canonical in-memory rows supplied to this validator."""
    if not isinstance(frame, pd.DataFrame):
        raise RowProofValidationError(f"{field}_not_dataframe")
    columns = list(frame.columns)
    if (not frame.columns.is_unique
            or any(not isinstance(name, str) for name in columns)):
        raise RowProofValidationError(f"{field}_column_names_ambiguous")
    if not set(KEY_COLUMNS).issubset(columns):
        raise RowProofValidationError(f"{field}_key_columns_missing")
    rows: list[tuple[tuple[str, pd.Timestamp, str], dict[str, Any]]] = []
    seen: set[tuple[str, pd.Timestamp, str]] = set()
    for values in frame.itertuples(index=False, name=None):
        row = dict(zip(columns, values, strict=True))
        key = _key(row, field)
        if key in seen:
            raise RowProofValidationError(f"{field}_duplicate_key")
        seen.add(key)
        normalized = {
            name: _canonical_value(row[name], f"{field}_{name}")
            for name in columns
        }
        rows.append((key, normalized))
    rows.sort(key=lambda item: item[0])
    payload = {
        "columns": columns,
        "rows": [row for _, row in rows],
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(ROW_FRAME_DOMAIN + encoded).hexdigest()


def _same_window(
    row: Mapping[str, Any], expected_start: pd.Timestamp,
    expected_end: pd.Timestamp, field: str,
) -> None:
    start = _utc(row.get("target_start_utc"), f"{field}_target_start")
    end = _utc(row.get("target_end_exclusive_utc"), f"{field}_target_end")
    if start != expected_start or end != expected_end:
        raise RowProofValidationError(f"{field}_target_window_mismatch")


def _optional_pair_null(row: Mapping[str, Any], id_field: str, sha_field: str,
                        field: str) -> None:
    if not _is_null(row.get(id_field)) or not _is_null(row.get(sha_field)):
        raise RowProofValidationError(f"{field}_proof_reference_must_be_null")


def _validate_artifact_refs(row: Mapping[str, Any], field: str) -> None:
    for path_field, sha_field in (
        ("proof_artifact_path", "proof_artifact_sha256"),
        ("evidence_artifact_path", "evidence_artifact_sha256"),
    ):
        path_value = _text(row.get(path_field), f"{field}_{path_field}")
        normalized = path_value.replace("\\", "/")
        if (normalized.startswith("/")
                or re.match(r"\A[A-Za-z]:", normalized)
                or any(part in {"", ".", ".."} for part in normalized.split("/"))):
            raise RowProofValidationError(f"{field}_{path_field}_unsafe")
        _sha(row.get(sha_field), f"{field}_{sha_field}")


def _hash_map(value: Any, expected_roles: set[str], field: str) -> dict[str, str]:
    if not isinstance(value, Mapping) or set(value) != expected_roles:
        raise RowProofValidationError(f"{field}_roles_invalid")
    return {role: _sha(value[role], f"{field}_{role}") for role in sorted(expected_roles)}


def _validate_input_bindings(
    value: Any,
    *,
    candidate_manifest_sha256: str,
    candidate_artifact_sha256: str,
    maturity_proof_manifest_sha256: str,
    availability_cutoff_utc: str | None,
) -> dict[str, Any]:
    required = {
        "contract_sha256_by_role", "receipt_sha256_by_role", "bundle_sha256",
        "partition", "partition_window_utc", "partition_cutoff_utc",
        "test_label_evaluation_as_of_utc", "test_label_evaluation_result_sha256",
    }
    if not isinstance(value, Mapping) or set(value) != required:
        raise RowProofValidationError("input_bindings_shape_invalid")
    contracts = _hash_map(
        value.get("contract_sha256_by_role"), CONTRACT_HASH_ROLES, "contract_hashes",
    )
    partition = value.get("partition")
    if (not isinstance(partition, str)
            or partition not in {"train", "calibration", "validation", "test"}):
        raise RowProofValidationError("partition_invalid")
    expected_receipt_roles = set(RECEIPT_HASH_ROLES)
    test_evaluation_receipt = value.get("test_label_evaluation_result_sha256")
    if partition == "test":
        expected_receipt_roles.add("test_label_evaluation")
        _sha(test_evaluation_receipt, "test_label_evaluation_result")
    elif test_evaluation_receipt is not None:
        raise RowProofValidationError("test_evaluation_receipt_unexpected")
    receipts = _hash_map(
        value.get("receipt_sha256_by_role"), expected_receipt_roles, "receipt_hashes",
    )
    raw_window = value.get("partition_window_utc")
    if (not isinstance(raw_window, Mapping)
            or set(raw_window) != {"start_utc", "end_exclusive_utc"}):
        raise RowProofValidationError("partition_window_shape_invalid")
    window_start = _utc(raw_window.get("start_utc"), "partition_window_start")
    window_end = _utc(raw_window.get("end_exclusive_utc"), "partition_window_end")
    assert window_start is not None and window_end is not None
    if window_start >= window_end:
        raise RowProofValidationError("partition_window_order_invalid")
    bundle = value.get("bundle_sha256")
    bundle_required = {
        "candidate_manifest", "candidate_artifact", "source_label_manifest",
        "source_label_artifact_sha256_by_role", "v3_label_bundle_manifest",
        "v3_label_artifact_sha256_by_role",
    }
    if not isinstance(bundle, Mapping) or set(bundle) != bundle_required:
        raise RowProofValidationError("bundle_hash_bindings_shape_invalid")
    normalized_bundle = {
        "candidate_manifest": _sha(bundle.get("candidate_manifest"), "candidate_manifest"),
        "candidate_artifact": _sha(bundle.get("candidate_artifact"), "candidate_artifact"),
        "source_label_manifest": _sha(bundle.get("source_label_manifest"), "source_label_manifest"),
        "source_label_artifact_sha256_by_role": _hash_map(
            bundle.get("source_label_artifact_sha256_by_role"),
            SOURCE_LABEL_ARTIFACT_ROLES, "source_label_artifact_hashes",
        ),
        "v3_label_bundle_manifest": _sha(
            bundle.get("v3_label_bundle_manifest"), "v3_label_bundle_manifest",
        ),
        "v3_label_artifact_sha256_by_role": _hash_map(
            bundle.get("v3_label_artifact_sha256_by_role"),
            V3_LABEL_ARTIFACT_ROLES, "v3_label_artifact_hashes",
        ),
    }
    if (normalized_bundle["candidate_manifest"] != candidate_manifest_sha256
            or normalized_bundle["candidate_artifact"] != candidate_artifact_sha256
            or normalized_bundle["v3_label_artifact_sha256_by_role"]["maturity_proof_manifest"]
               != maturity_proof_manifest_sha256):
        raise RowProofValidationError("input_bundle_hash_binding_mismatch")
    if any(
        normalized_bundle["source_label_artifact_sha256_by_role"][role]
        != normalized_bundle["v3_label_artifact_sha256_by_role"][role]
        for role in SOURCE_LABEL_ARTIFACT_ROLES
    ):
        raise RowProofValidationError("copied_source_label_artifact_hash_mismatch")
    supplied_cutoff_value = value.get("partition_cutoff_utc")
    supplied_cutoff = (
        _utc(supplied_cutoff_value, "input_partition_cutoff")
        if supplied_cutoff_value is not None else None
    )
    requested_cutoff = (
        _utc(availability_cutoff_utc, "availability_cutoff")
        if availability_cutoff_utc is not None else None
    )
    if supplied_cutoff != requested_cutoff:
        raise RowProofValidationError("input_partition_cutoff_mismatch")
    if supplied_cutoff is None:
        raise RowProofValidationError("partition_cutoff_missing")
    raw_test_as_of = value.get("test_label_evaluation_as_of_utc")
    test_as_of = (
        _utc(raw_test_as_of, "test_label_evaluation_as_of")
        if raw_test_as_of is not None else None
    )
    if partition == "test":
        if test_as_of is None or test_as_of < window_end:
            raise RowProofValidationError("test_evaluation_as_of_before_test_end")
        if (supplied_cutoff != test_as_of
                or receipts.get("test_label_evaluation")
                   != test_evaluation_receipt):
            raise RowProofValidationError("test_evaluation_receipt_or_cutoff_mismatch")
    else:
        if test_as_of is not None:
            raise RowProofValidationError("test_evaluation_as_of_unexpected")
        if supplied_cutoff != window_end:
            raise RowProofValidationError("partition_cutoff_does_not_match_window_end")
    return {
        "contract_sha256_by_role": contracts,
        "receipt_sha256_by_role": receipts,
        "bundle_sha256": normalized_bundle,
        "partition": partition,
        "partition_window_utc": {
            "start_utc": window_start.isoformat(),
            "end_exclusive_utc": window_end.isoformat(),
        },
        "test_label_evaluation_result_sha256": test_evaluation_receipt,
        "test_label_evaluation_as_of_utc": (
            test_as_of.isoformat() if test_as_of is not None else None
        ),
        "partition_cutoff_utc": (
            supplied_cutoff.isoformat() if supplied_cutoff is not None else None
        ),
    }


def _canonical_json_sha256(value: Any, field: str) -> str:
    try:
        raw = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise RowProofValidationError(f"{field}_not_canonical_json") from error
    return hashlib.sha256(raw).hexdigest()


def _domain_json_sha256(domain: bytes, value: Any, field: str) -> str:
    try:
        raw = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise RowProofValidationError(f"{field}_not_canonical_json") from error
    return hashlib.sha256(domain + raw).hexdigest()


def _validate_crosswalk_validation_result(
    result: Any,
    entry: Mapping[str, Any],
    input_bindings: Mapping[str, Any],
) -> dict[str, str]:
    if not isinstance(result, Mapping):
        raise RowProofValidationError("crosswalk_validation_result_invalid")
    payload = dict(result)
    result_sha256 = _sha(payload.pop("result_sha256", None), "crosswalk_result")
    receipts = input_bindings["receipt_sha256_by_role"]
    bundle = input_bindings["bundle_sha256"]
    contracts = input_bindings["contract_sha256_by_role"]
    expected_artifact_sha256 = bundle["v3_label_artifact_sha256_by_role"][
        "candidate_label_crosswalk"
    ]
    entries = result.get("candidate_label_crosswalk")
    if (type(result.get("schema_version")) is not int
            or result.get("schema_version") != 1
            or result.get("status") != "computed"
            or result.get("verifier_id") != CROSSWALK_VALIDATOR_ID
            or result.get("crosswalk_artifact_sha256") != expected_artifact_sha256
            or result.get("cohort_binding_contract_sha256") != contracts["cohort"]
            or result.get("candidate_inventory_result_sha256")
               != receipts["candidate_inventory"]
            or result.get("crosswalk_manifest_binding_validated") is not False
            or result.get("source_receipts_validated") is not False
            or result.get("settled_label_receipts_validated") is not False
            or result.get("label_rows_and_proofs_validated") is not False
            or result.get("expected_cohort_completeness_proven") is not False
            or result.get("training_allowed") is not False
            or result.get("scoring_allowed") is not False
            or any(result.get(flag) is not False for flag in (
                "writes_performed", "provider_requests_performed",
                "network_requests_performed", "training_invoked",
                "scoring_invoked",
            ))
            or not isinstance(entries, list)
            or len(entries) > 2_048
            or type(result.get("crosswalk_entry_count")) is not int
            or result.get("crosswalk_entry_count") != len(entries)
            or entries.count(dict(entry)) != 1):
        raise RowProofValidationError("crosswalk_validation_result_binding_mismatch")
    verifier_code_sha256 = _sha(
        result.get("verifier_code_sha256"), "crosswalk_verifier_code",
    )
    if receipts.get("crosswalk_validation") != result_sha256:
        raise RowProofValidationError("crosswalk_validation_receipt_hash_mismatch")
    if _domain_json_sha256(
        CROSSWALK_DOMAIN, entries, "crosswalk_payload",
    ) != result.get("candidate_label_crosswalk_sha256"):
        raise RowProofValidationError("crosswalk_validation_entries_hash_mismatch")
    if _domain_json_sha256(
        CROSSWALK_RESULT_DOMAIN, payload, "crosswalk_validation_result",
    ) != result_sha256:
        raise RowProofValidationError("crosswalk_validation_result_hash_invalid")
    return {
        "verifier_code_sha256": verifier_code_sha256,
        "result_sha256": result_sha256,
        "crosswalk_artifact_sha256": expected_artifact_sha256,
    }


def _validate_candidate_inventory_result(
    result: Any,
    entry: Mapping[str, Any],
    input_bindings: Mapping[str, Any],
) -> dict[str, Any]:
    if not isinstance(result, Mapping):
        raise RowProofValidationError("candidate_inventory_result_invalid")
    payload = dict(result)
    result_sha256 = _sha(payload.pop("result_sha256", None), "candidate_inventory_result")
    groups = result.get("candidate_issue_groups")
    receipts = input_bindings["receipt_sha256_by_role"]
    if (type(result.get("schema_version")) is not int
            or result.get("schema_version") != 1
            or result.get("status") != "computed"
            or result.get("verifier_id") != CANDIDATE_INVENTORY_VERIFIER_ID
            or result.get("candidate_root")
               != "data/wildfire_refresh/operational_candidates_v3"
            or result.get("manifest_authentication")
               != "unsigned_local_self_consistency_only"
            or result.get("source_evidence_reverified") is not False
            or result.get("complete_local_root_scan") is not True
            or result.get("writes_performed") is not False
            or result.get("provider_requests_performed") is not False
            or result.get("network_requests_performed") is not False
            or result.get("training_invoked") is not False
            or result.get("scoring_invoked") is not False
            or not isinstance(groups, list)
            or not groups
            or len(groups) > 2_048
            or result_sha256 != receipts["candidate_inventory"]):
        raise RowProofValidationError("candidate_inventory_result_binding_mismatch")
    code_sha256 = _sha(
        result.get("verifier_code_sha256"), "candidate_inventory_verifier_code",
    )
    normalized_groups: list[dict[str, Any]] = []
    issue_seen: set[str] = set()
    vintage_seen: set[str] = set()
    for group in groups:
        if not isinstance(group, Mapping):
            raise RowProofValidationError("candidate_inventory_group_invalid")
        issue = _canonical_utc_text(
            group.get("issue_time_utc"), "inventory_issue_time",
        )
        issue_value = issue.isoformat().replace("+00:00", "Z")
        vintage = _text(group.get("source_vintage_id"), "inventory_source_vintage_id")
        _text(group.get("candidate_id"), "inventory_candidate_id")
        _text(group.get("feature_snapshot_id"), "inventory_feature_snapshot_id")
        _sha(group.get("candidate_manifest_sha256"), "inventory_candidate_manifest")
        _sha(group.get("candidate_artifact_sha256"), "inventory_candidate_artifact")
        row_count = group.get("row_count")
        group_manifest_bytes = group.get("manifest_bytes")
        group_artifact_bytes = group.get("artifact_bytes")
        if type(row_count) is not int or not 0 < row_count <= MAX_ROWS_PER_ISSUE:
            raise RowProofValidationError("candidate_inventory_group_row_count_invalid")
        if (type(group_manifest_bytes) is not int
                or not 0 < group_manifest_bytes <= 1024 * 1024
                or type(group_artifact_bytes) is not int
                or not 0 < group_artifact_bytes <= 256 * 1024 * 1024):
            raise RowProofValidationError("candidate_inventory_group_byte_count_invalid")
        if issue_value in issue_seen or vintage in vintage_seen:
            raise RowProofValidationError("candidate_inventory_group_identity_duplicate")
        issue_seen.add(issue_value)
        vintage_seen.add(vintage)
        normalized_groups.append(dict(group))
    if (_domain_json_sha256(
            CANDIDATE_INVENTORY_DOMAIN, normalized_groups,
            "candidate_inventory_groups",
        ) != result.get("candidate_issue_inventory_sha256")
            or _domain_json_sha256(
                CANDIDATE_INVENTORY_RESULT_DOMAIN, payload,
                "candidate_inventory_result",
            ) != result_sha256):
        raise RowProofValidationError("candidate_inventory_result_hash_invalid")
    row_counts = [group["row_count"] for group in normalized_groups]
    manifest_bytes = [group.get("manifest_bytes") for group in normalized_groups]
    artifact_bytes = [group.get("artifact_bytes") for group in normalized_groups]
    if (type(result.get("candidate_bundle_count")) is not int
            or type(result.get("candidate_row_count")) is not int
            or type(result.get("candidate_rows_verified")) is not int
            or type(result.get("manifest_bytes_read")) is not int
            or type(result.get("candidate_artifact_bytes_verified")) is not int
            or any(type(value) is not int or value <= 0
                   for value in manifest_bytes + artifact_bytes)
            or sum(row_counts) > 8_000_000
            or sum(manifest_bytes) > 64 * 1024 * 1024
            or sum(artifact_bytes) > 4 * 1024 * 1024 * 1024
            or result.get("candidate_bundle_count") != len(groups)
            or result.get("candidate_row_count") != sum(row_counts)
            or result.get("candidate_rows_verified") != sum(row_counts)
            or result.get("manifest_bytes_read") != sum(manifest_bytes)
            or result.get("candidate_artifact_bytes_verified") != sum(artifact_bytes)
            or result.get("candidate_manifest_sha256_values")
               != sorted(group["candidate_manifest_sha256"] for group in groups)
            or result.get("candidate_artifact_sha256_values")
               != sorted(group["candidate_artifact_sha256"] for group in groups)):
        raise RowProofValidationError("candidate_inventory_summary_mismatch")
    matches = [
        group for group in groups
        if group.get("candidate_id") == entry.get("candidate_id")
        and _utc(group.get("issue_time_utc"), "inventory_issue_time")
           == _utc(entry.get("issue_time_utc"), "crosswalk_issue_time")
        and group.get("source_vintage_id") == entry.get("source_vintage_id")
        and group.get("feature_snapshot_id") == entry.get("feature_snapshot_id")
        and group.get("candidate_manifest_sha256")
           == entry.get("candidate_manifest_sha256")
        and group.get("candidate_artifact_sha256")
           == entry.get("candidate_artifact_sha256")
    ]
    if len(matches) != 1:
        raise RowProofValidationError("candidate_inventory_crosswalk_group_mismatch")
    return {
        "verifier_code_sha256": code_sha256,
        "result_sha256": result_sha256,
        "candidate_issue_inventory_sha256": result["candidate_issue_inventory_sha256"],
        "expected_candidate_rows": matches[0]["row_count"],
    }


def validate_issue_row_bindings(
    *,
    candidate_rows: pd.DataFrame,
    settled_label_rows: pd.DataFrame,
    maturity_proof_rows: pd.DataFrame,
    opportunity_proof_rows: pd.DataFrame,
    positive_proof_rows: pd.DataFrame,
    crosswalk_entry: Mapping[str, Any],
    candidate_inventory_result: Mapping[str, Any],
    crosswalk_validation_result: Mapping[str, Any],
    input_bindings: Mapping[str, Any],
    candidate_id: str,
    feature_snapshot_id: str,
    candidate_manifest_sha256: str,
    candidate_artifact_sha256: str,
    maturity_proof_manifest_sha256: str,
    label_vintage_id: str,
    availability_cutoff_utc: str | None = None,
) -> dict[str, Any]:
    """Check one issue-time group and return structural diagnostics only.

    The caller must bound Parquet reads to a single issue group, verify the
    immutable bundle manifests/artifact hashes first, and validate the
    crosswalk artifact separately. This function does not authenticate any
    source or proof producer and its result must never authorize training.
    """
    if not isinstance(crosswalk_entry, Mapping):
        raise RowProofValidationError("crosswalk_entry_invalid")
    if not isinstance(availability_cutoff_utc, (str, type(None))):
        raise RowProofValidationError("availability_cutoff_invalid")

    candidate_manifest_sha256 = _sha(
        candidate_manifest_sha256, "candidate_manifest",
    )
    candidate_artifact_sha256 = _sha(
        candidate_artifact_sha256, "candidate_artifact",
    )
    maturity_proof_manifest_sha256 = _sha(
        maturity_proof_manifest_sha256, "maturity_proof_manifest",
    )
    input_bindings_normalized = _validate_input_bindings(
        input_bindings,
        candidate_manifest_sha256=candidate_manifest_sha256,
        candidate_artifact_sha256=candidate_artifact_sha256,
        maturity_proof_manifest_sha256=maturity_proof_manifest_sha256,
        availability_cutoff_utc=availability_cutoff_utc,
    )
    crosswalk_result = _validate_crosswalk_validation_result(
        crosswalk_validation_result, crosswalk_entry, input_bindings_normalized,
    )
    inventory_result = _validate_candidate_inventory_result(
        candidate_inventory_result, crosswalk_entry, input_bindings_normalized,
    )
    if (crosswalk_validation_result.get("candidate_issue_inventory_sha256")
            != inventory_result["candidate_issue_inventory_sha256"]):
        raise RowProofValidationError("crosswalk_inventory_digest_mismatch")
    expected_candidate_rows = inventory_result["expected_candidate_rows"]
    label_vintage_id = _text(label_vintage_id, "label_vintage_id")
    crosswalk_issue = _utc(crosswalk_entry.get("issue_time_utc"), "crosswalk_issue_time")
    crosswalk_vintage = _text(
        crosswalk_entry.get("source_vintage_id"), "crosswalk_source_vintage_id",
    )
    candidate_id = _text(candidate_id, "candidate_id")
    feature_snapshot_id = _text(feature_snapshot_id, "feature_snapshot_id")
    assert crosswalk_issue is not None
    expected_key_prefix = (crosswalk_issue, crosswalk_vintage)
    partition_window = input_bindings_normalized["partition_window_utc"]
    partition_start = _utc(
        partition_window["start_utc"], "partition_window_start",
    )
    partition_end = _utc(
        partition_window["end_exclusive_utc"], "partition_window_end",
    )
    assert partition_start is not None and partition_end is not None
    if not partition_start <= crosswalk_issue < partition_end:
        raise RowProofValidationError("issue_time_outside_partition_window")
    if (crosswalk_entry.get("candidate_id") != candidate_id
            or crosswalk_entry.get("feature_snapshot_id") != feature_snapshot_id
            or candidate_id != f"candidate_v3_{feature_snapshot_id}"
            or crosswalk_entry.get("candidate_manifest_sha256") != candidate_manifest_sha256
            or crosswalk_entry.get("candidate_artifact_sha256") != candidate_artifact_sha256):
        raise RowProofValidationError("crosswalk_v3_candidate_pin_mismatch")
    source_candidate_manifest_sha256 = _sha(
        crosswalk_entry.get("source_candidate_manifest_sha256"),
        "source_candidate_manifest",
    )
    source_candidate_artifact_sha256 = _sha(
        crosswalk_entry.get("source_candidate_artifact_sha256"),
        "source_candidate_artifact",
    )
    outcome_manifest_sha256 = _sha(
        crosswalk_entry.get("outcome_manifest_sha256"), "outcome_manifest",
    )
    source_candidate_id = _text(
        crosswalk_entry.get("source_candidate_id"), "source_candidate_id",
    )
    outcome_snapshot_id = _text(
        crosswalk_entry.get("outcome_snapshot_id"), "outcome_snapshot_id",
    )
    outcome_artifact_set_sha256 = _sha(
        crosswalk_entry.get("outcome_artifact_set_sha256"),
        "outcome_artifact_set",
    )

    frames = {
        "candidate": candidate_rows,
        "settled_labels": settled_label_rows,
        "maturity_proofs": maturity_proof_rows,
        "opportunity_proofs": opportunity_proof_rows,
        "positive_proofs": positive_proof_rows,
    }
    if any(not isinstance(frame, pd.DataFrame) for frame in frames.values()):
        raise RowProofValidationError("row_frame_invalid")
    frame_counts = {name: len(frame) for name, frame in frames.items()}
    if (any(count > MAX_ROWS_PER_ISSUE for count in frame_counts.values())
            or any(count > expected_candidate_rows for count in frame_counts.values())
            or sum(frame_counts.values()) > 4 * expected_candidate_rows):
        raise RowProofValidationError("issue_row_limit_exceeded")

    candidate_by_key = _row_map(
        candidate_rows,
        (*KEY_COLUMNS, "target_start_utc", "target_end_exclusive_utc",
         "feature_snapshot_id", "data_status", "is_synthetic"),
        "candidate",
    )
    labels_by_key = _row_map(settled_label_rows, LABEL_COLUMNS, "settled_labels")
    maturity = _row_map(maturity_proof_rows, MATURITY_COLUMNS, "maturity_proofs")
    opportunity = _row_map(
        opportunity_proof_rows, OPPORTUNITY_COLUMNS, "opportunity_proofs",
    )
    positive = _row_map(positive_proof_rows, POSITIVE_COLUMNS, "positive_proofs")
    consumed_frame_sha256_by_role = {
        name: _frame_sha256(frame, name)
        for name, frame in frames.items()
    }
    consumed_frame_columns_by_role = {
        name: list(frame.columns)
        for name, frame in frames.items()
    }
    row_total = sum(frame_counts.values())
    if (not candidate_by_key
            or len(candidate_by_key) != expected_candidate_rows
            or len(labels_by_key) != expected_candidate_rows):
        raise RowProofValidationError("candidate_label_row_count_mismatch")

    for key, row in candidate_by_key.items():
        if key[1:3] != expected_key_prefix:
            raise RowProofValidationError("candidate_crosswalk_key_mismatch")
        issue = key[1]
        start = _utc(row.get("target_start_utc"), "candidate_target_start")
        end = _utc(row.get("target_end_exclusive_utc"), "candidate_target_end")
        assert start is not None and end is not None
        if start != issue or end != issue + pd.Timedelta(hours=24):
            raise RowProofValidationError("candidate_target_window_mismatch")
        if row.get("data_status") not in {"ready", "insufficient_data"}:
            raise RowProofValidationError("candidate_data_status_invalid")
        if row.get("feature_snapshot_id") != feature_snapshot_id:
            raise RowProofValidationError("candidate_feature_snapshot_mismatch")
        if (type(row.get("is_synthetic")) not in (bool, np.bool_)
                or bool(row.get("is_synthetic"))):
            raise RowProofValidationError("candidate_synthetic_row_forbidden")

    if set(candidate_by_key) != set(labels_by_key):
        raise RowProofValidationError("candidate_label_key_coverage_mismatch")

    cutoff = (
        _utc(availability_cutoff_utc, "availability_cutoff")
        if availability_cutoff_utc is not None else None
    )
    expected_maturity_keys: set[tuple[str, pd.Timestamp, str]] = set()
    expected_opportunity_keys: set[tuple[str, pd.Timestamp, str]] = set()
    expected_positive_keys: set[tuple[str, pd.Timestamp, str]] = set()
    settled_count = positive_count = negative_count = unknown_count = 0
    late_count = late_positive_count = late_negative_count = 0
    eligible_positive_count = eligible_negative_count = 0
    late_keys: list[tuple[str, pd.Timestamp, str]] = []
    for key, label in labels_by_key.items():
        if key[1:3] != expected_key_prefix:
            raise RowProofValidationError("label_crosswalk_key_mismatch")
        candidate = candidate_by_key[key]
        issue = key[1]
        target_start = _utc(label.get("target_start_utc"), "label_target_start")
        target_end = _utc(label.get("target_end_exclusive_utc"), "label_target_end")
        assert target_start is not None and target_end is not None
        if (target_start != issue or target_end != issue + pd.Timedelta(hours=24)
                or target_start != _utc(candidate.get("target_start_utc"), "candidate_target_start")
                or target_end != _utc(candidate.get("target_end_exclusive_utc"), "candidate_target_end")):
            raise RowProofValidationError("label_candidate_window_mismatch")
        if (label.get("candidate_manifest_sha256") != source_candidate_manifest_sha256
                or label.get("candidate_artifact_sha256") != source_candidate_artifact_sha256
                or label.get("outcome_manifest_sha256") != outcome_manifest_sha256):
            raise RowProofValidationError("label_original_lineage_mismatch")
        if label.get("maturity_proof_manifest_sha256") != maturity_proof_manifest_sha256:
            raise RowProofValidationError("label_maturity_manifest_hash_mismatch")
        if label.get("label_vintage_id") != label_vintage_id:
            raise RowProofValidationError("label_vintage_id_mismatch")
        state = label.get("label_status")
        if not isinstance(state, str) or state not in LABEL_STATES:
            raise RowProofValidationError("label_state_invalid")
        target = label.get("label_detection_any")
        expected_target = LABEL_STATES[state]
        if expected_target is None:
            if not _is_null(target):
                raise RowProofValidationError("unknown_label_target_must_be_null")
            _optional_pair_null(
                label, "maturity_proof_id", "maturity_proof_sha256", "unknown_maturity",
            )
            _optional_pair_null(
                label, "opportunity_proof_id", "opportunity_proof_sha256", "unknown_opportunity",
            )
            _optional_pair_null(
                label, "positive_proof_id", "positive_proof_sha256", "unknown_positive",
            )
            unknown_count += 1
            continue
        if (isinstance(target, (bool, np.bool_)) or _is_null(target)
                or not isinstance(target, (int, float, np.integer, np.floating))
                or float(target) != expected_target):
            raise RowProofValidationError("settled_label_target_mismatch")
        available = _utc(label.get("label_available_at_utc"), "label_available_at")
        assert available is not None
        if available < target_end:
            raise RowProofValidationError("label_available_before_target_end")
        is_late = cutoff is not None and available > cutoff
        if is_late:
            late_count += 1
            late_keys.append(key)
        expected_maturity_keys.add(key)
        settled_count += 1
        if state == "positive_settled":
            expected_positive_keys.add(key)
            positive_count += 1
            if is_late:
                late_positive_count += 1
            else:
                eligible_positive_count += 1
            _optional_pair_null(
                label, "opportunity_proof_id", "opportunity_proof_sha256", "positive_opportunity",
            )
        else:
            expected_opportunity_keys.add(key)
            negative_count += 1
            if is_late:
                late_negative_count += 1
            else:
                eligible_negative_count += 1
            _optional_pair_null(
                label, "positive_proof_id", "positive_proof_sha256", "negative_positive",
            )

    if (set(maturity) != expected_maturity_keys
            or set(opportunity) != expected_opportunity_keys
            or set(positive) != expected_positive_keys):
        raise RowProofValidationError("state_specific_proof_key_coverage_mismatch")

    for key, label in labels_by_key.items():
        state = label["label_status"]
        if state == "unknown":
            continue
        maturity_proof = maturity[key]
        _same_window(maturity_proof, key[1], key[1] + pd.Timedelta(hours=24), "maturity_proof")
        if (label.get("maturity_proof_id") != maturity_proof.get("proof_id")
                or label.get("maturity_proof_sha256") != maturity_proof.get("proof_sha256")
                or type(maturity_proof.get("provider_maturity_verified")) not in (bool, np.bool_)
                or not bool(maturity_proof.get("provider_maturity_verified"))
                or maturity_proof.get("outcome_manifest_sha256") != outcome_manifest_sha256
                or _utc(maturity_proof.get("label_available_at_utc"), "maturity_available_at")
                   != _utc(label.get("label_available_at_utc"), "label_available_at")
                or _utc(maturity_proof.get("label_available_at_utc"), "maturity_available_at")
                   < key[1] + pd.Timedelta(hours=24)
                or _sha(maturity_proof.get("provider_maturity_evidence_sha256"),
                        "maturity_evidence")
                   != _sha(maturity_proof.get("evidence_artifact_sha256"),
                           "maturity_evidence_artifact")
                or _sha(maturity_proof.get("proof_sha256"), "maturity_proof")
                   != _proof_sha256(maturity_proof, MATURITY_HASH_FIELDS, "maturity_proof")):
            raise RowProofValidationError("maturity_proof_row_invalid")
        _validate_artifact_refs(maturity_proof, "maturity_proof")

        if state == "negative_settled":
            proof = opportunity[key]
            _same_window(proof, key[1], key[1] + pd.Timedelta(hours=24), "opportunity_proof")
            if (label.get("opportunity_proof_id") != proof.get("proof_id")
                    or label.get("opportunity_proof_sha256") != proof.get("proof_sha256")
                    or type(proof.get("opportunity_complete")) not in (bool, np.bool_)
                    or not bool(proof.get("opportunity_complete"))
                    or proof.get("outcome_manifest_sha256") != outcome_manifest_sha256
                    or _sha(proof.get("evidence_artifact_sha256"), "opportunity_evidence")
                       != proof.get("evidence_artifact_sha256")
                    or _sha(proof.get("proof_sha256"), "opportunity_proof")
                       != _proof_sha256(proof, OPPORTUNITY_HASH_FIELDS, "opportunity_proof")):
                raise RowProofValidationError("negative_opportunity_proof_row_invalid")
            _validate_artifact_refs(proof, "opportunity_proof")

        if state == "positive_settled":
            proof = positive[key]
            _same_window(proof, key[1], key[1] + pd.Timedelta(hours=24), "positive_proof")
            count = proof.get("qualifying_observation_count")
            if (label.get("positive_proof_id") != proof.get("proof_id")
                    or label.get("positive_proof_sha256") != proof.get("proof_sha256")
                    or type(proof.get("spatial_checks_verified")) not in (bool, np.bool_)
                    or not bool(proof.get("spatial_checks_verified"))
                    or isinstance(count, (bool, np.bool_))
                    or not isinstance(count, (int, float, np.integer, np.floating))
                    or not math.isfinite(float(count)) or not float(count).is_integer()
                    or int(count) <= 0
                    or proof.get("outcome_manifest_sha256") != outcome_manifest_sha256
                    or _sha(proof.get("evidence_artifact_sha256"), "positive_evidence")
                       != proof.get("evidence_artifact_sha256")
                    or _sha(proof.get("proof_sha256"), "positive_proof")
                       != _proof_sha256(proof, POSITIVE_HASH_FIELDS, "positive_proof")):
                raise RowProofValidationError("positive_observation_proof_row_invalid")
            _validate_artifact_refs(proof, "positive_observation_proof")

    crosswalk_entry_sha256 = _canonical_json_sha256(
        dict(crosswalk_entry), "crosswalk_entry",
    )
    late_keys_sha256 = (
        _canonical_json_sha256(
            [
                {
                    "grid_id": grid_id,
                    "issue_time_utc": issue_time.isoformat(),
                    "source_vintage_id": source_vintage_id,
                }
                for grid_id, issue_time, source_vintage_id in sorted(
                    late_keys, key=lambda item: (item[0], item[1], item[2]),
                )
            ],
            "late_label_keys",
        )
        if cutoff is not None else None
    )
    result_payload = {
        "schema_version": 1,
        "verifier_id": VERIFIER_ID,
        "verifier_code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "verifier_code_pin_authenticated": False,
        "issue_time_utc": crosswalk_issue.isoformat(),
        "source_vintage_id": crosswalk_vintage,
        "candidate_id": candidate_id,
        "feature_snapshot_id": feature_snapshot_id,
        "candidate_manifest_sha256": candidate_manifest_sha256,
        "candidate_artifact_sha256": candidate_artifact_sha256,
        "source_candidate_id": source_candidate_id,
        "source_candidate_manifest_sha256": source_candidate_manifest_sha256,
        "source_candidate_artifact_sha256": source_candidate_artifact_sha256,
        "outcome_snapshot_id": outcome_snapshot_id,
        "outcome_manifest_sha256": outcome_manifest_sha256,
        "outcome_artifact_set_sha256": outcome_artifact_set_sha256,
        "crosswalk_entry_sha256": crosswalk_entry_sha256,
        "crosswalk_validation_result_sha256": crosswalk_result["result_sha256"],
        "crosswalk_validation_verifier_code_sha256": (
            crosswalk_result["verifier_code_sha256"]
        ),
        "candidate_inventory_result_sha256": inventory_result["result_sha256"],
        "candidate_inventory_verifier_code_sha256": (
            inventory_result["verifier_code_sha256"]
        ),
        "expected_candidate_rows_from_inventory": expected_candidate_rows,
        "maturity_proof_manifest_sha256": maturity_proof_manifest_sha256,
        "label_vintage_id": label_vintage_id,
        "input_bindings": input_bindings_normalized,
        "consumed_frame_sha256_by_role": consumed_frame_sha256_by_role,
        "consumed_frame_columns_by_role": consumed_frame_columns_by_role,
        "candidate_rows": len(candidate_by_key),
        "settled_label_rows": settled_count,
        "positive_rows": positive_count,
        "negative_rows": negative_count,
        "unknown_rows": unknown_count,
        "late_label_rows_excluded": late_count if cutoff is not None else None,
        "late_label_key_sha256": late_keys_sha256,
        "late_positive_rows_excluded": late_positive_count if cutoff is not None else None,
        "late_negative_rows_excluded": late_negative_count if cutoff is not None else None,
        "eligible_positive_rows": eligible_positive_count if cutoff is not None else None,
        "eligible_negative_rows": eligible_negative_count if cutoff is not None else None,
        "maturity_proof_rows": len(maturity),
        "opportunity_proof_rows": len(opportunity),
        "positive_proof_rows": len(positive),
        "total_rows_indexed_for_issue": row_total,
        "candidate_label_key_coverage_computed": True,
        "state_specific_proof_coverage_computed": True,
        "canonical_proof_row_hashes_matched": True,
        "row_availability_compared_to_supplied_cutoff": cutoff is not None,
        "issue_time_within_supplied_partition_window": True,
        "partition_window_authenticated": False,
        "partition_cutoff_authenticated": False,
        "test_evaluation_as_of_authenticated": False,
        "input_parquet_decompression_bounds_verified": False,
        "row_limits": {
            "max_rows_per_issue_table": expected_candidate_rows,
            "max_total_rows_per_issue": 4 * expected_candidate_rows,
            "absolute_max_rows_per_issue_table": MAX_ROWS_PER_ISSUE,
            "absolute_max_total_rows_per_issue": MAX_TOTAL_ROWS_PER_ISSUE,
            "observed_total_rows_indexed": row_total,
        },
        "execution": {
            "candidate_rows_consumed": True,
            "label_rows_read": True,
            "proof_rows_read": True,
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
        "external_proof_artifacts_opened": False,
        "source_authenticity_verified": False,
        "maturity_authenticity_verified": False,
        "opportunity_authenticity_verified": False,
        "training_authorized": False,
        "scoring_authorized": False,
        "trainer_invoked": False,
        "model_deserialized": False,
        "scores_computed": False,
        "provider_requests_performed": False,
        "network_requests_performed": False,
        "writes_performed": False,
        "execution_disabled": True,
        "status": "computed_unverified",
        "trust_limitations": [
            "input artifact hashes and manifests must be verified by a separate reader",
            "frame digests bind supplied in-memory values but do not prove those values came from the pinned artifact bytes",
            "crosswalk result structure and hash are recomputed, but verifier code pin approval is not independently checked here",
            "external proof JSON and source artifacts were not opened by this validator",
            "self-asserted proof fields do not authenticate provider or independent verifier activity",
            "partition bounds and cutoff are compared to supplied metadata; a trusted split receipt must authenticate them before acceptance",
        ],
    }
    result_payload["result_sha256"] = hashlib.sha256(
        RESULT_DOMAIN + json.dumps(
            result_payload, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    return result_payload


def main() -> int:
    print(json.dumps({
        "schema_version": 1,
        "verifier_id": VERIFIER_ID,
        "status": "blocked",
        "blockers": ["row_frames_and_crosswalk_entry_must_be_supplied_by_a_bounded_reader"],
        "training_authorized": False,
        "scoring_authorized": False,
        "execution_disabled": True,
    }, ensure_ascii=False, indent=2, sort_keys=True))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
