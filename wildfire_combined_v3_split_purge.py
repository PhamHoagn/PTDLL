"""Deterministic v3 issue-time assignment and target-window purge verifier.

This module is pure and offline. It accepts a complete, unique issue-group
inventory produced from the pinned candidate cohort; it does not read or write
project data, call providers, or infer missing issue groups.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import wildfire_prospective_contracts as contracts


MEMBERSHIP_DOMAIN = b"wildfire-combined-v3-issue-split-membership-v1\n"
PURGE_DOMAIN = b"wildfire-combined-v3-target-window-purge-v1\n"
RESULT_DOMAIN = b"wildfire-combined-v3-split-purge-result-v1\n"
INVENTORY_DOMAIN = b"wildfire-combined-v3-candidate-issue-inventory-v1\n"
VERIFIER_CODE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
UTC = timezone.utc
CUTOFF_KEYS = (
    "train_start_utc", "train_end_exclusive_utc", "calibration_start_utc",
    "validation_start_utc", "test_start_utc", "test_end_exclusive_utc",
)
BOUNDARIES = (
    ("train_to_calibration", "train_end_exclusive_utc"),
    ("calibration_to_validation", "validation_start_utc"),
    ("validation_to_test", "test_start_utc"),
)


class SplitPurgeError(ValueError):
    """Stable failure from the v3 split and purge verifier."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _canonical_utc_second(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise SplitPurgeError(f"{field}_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError) as error:
        raise SplitPurgeError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise SplitPurgeError(f"{field}_must_be_explicit_utc")
    fraction = re.search(r"\.(\d+)(?=(?:Z|[+-]\d{2}:\d{2})$)", value)
    if parsed.microsecond or (
        fraction is not None and any(digit != "0" for digit in fraction.group(1))
    ):
        raise SplitPurgeError(f"{field}_precision_invalid")
    return parsed.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise SplitPurgeError("split_purge_payload_not_canonical") from error


def _domain_hash(domain: bytes, payload: Any) -> str:
    return hashlib.sha256(domain + _canonical_json(payload)).hexdigest()


def _is_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _cutoffs(value: Any) -> tuple[dict[str, str], dict[str, datetime]]:
    if not isinstance(value, Mapping) or set(value) != set(CUTOFF_KEYS):
        raise SplitPurgeError("split_purge_cutoff_keys_invalid")
    canonical = {
        key: _canonical_utc_second(value[key], key) for key in CUTOFF_KEYS
    }
    parsed = {
        key: datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        for key, timestamp in canonical.items()
    }
    if not (
        parsed["train_start_utc"] < parsed["train_end_exclusive_utc"]
        and parsed["train_end_exclusive_utc"] == parsed["calibration_start_utc"]
        and parsed["calibration_start_utc"] < parsed["validation_start_utc"]
        and parsed["validation_start_utc"] < parsed["test_start_utc"]
        and parsed["test_start_utc"] < parsed["test_end_exclusive_utc"]
    ):
        raise SplitPurgeError("split_purge_cutoffs_not_contiguous_and_increasing")
    return canonical, parsed


def verify_issue_time_split(
    candidate_issue_groups: Sequence[Mapping[str, Any]],
    split_cutoffs_utc: Mapping[str, Any],
    *,
    minimum_issue_groups_per_partition: int = 3,
    evaluation_policy_sha256: str,
    cohort_binding_contract_sha256: str,
) -> dict[str, Any]:
    """Recompute cohort membership and 24-hour boundary purge hashes.

    The inventory must contain one entry per candidate issue time, including
    groups that become purged. Upstream pinned source verification remains
    responsible for proving that this inventory is complete for the bundle.
    """
    if not isinstance(candidate_issue_groups, Sequence) or isinstance(
        candidate_issue_groups, (str, bytes, bytearray)
    ):
        raise SplitPurgeError("split_purge_issue_inventory_invalid")
    cutoffs, parsed_cutoffs = _cutoffs(split_cutoffs_utc)
    if (
        not isinstance(minimum_issue_groups_per_partition, int)
        or isinstance(minimum_issue_groups_per_partition, bool)
        or minimum_issue_groups_per_partition < 1
    ):
        raise SplitPurgeError("split_purge_minimum_group_rule_invalid")
    if not _is_sha256(evaluation_policy_sha256) or not _is_sha256(
        cohort_binding_contract_sha256
    ):
        raise SplitPurgeError("split_purge_policy_or_cohort_hash_invalid")
    groups: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in candidate_issue_groups:
        if not isinstance(raw, Mapping):
            raise SplitPurgeError("split_purge_issue_group_invalid")
        issue_time = _canonical_utc_second(raw.get("issue_time_utc"), "issue_time_utc")
        try:
            contracts.canonical_combined_issue_time(issue_time)
        except ValueError as error:
            raise SplitPurgeError(f"split_purge_{error}") from error
        snapshot_id = raw.get("feature_snapshot_id")
        if not isinstance(snapshot_id, str) or not snapshot_id.strip():
            raise SplitPurgeError("split_purge_feature_snapshot_id_invalid")
        candidate_manifest_sha256 = raw.get("candidate_manifest_sha256")
        candidate_artifact_sha256 = raw.get("candidate_artifact_sha256")
        if not _is_sha256(candidate_manifest_sha256) or not _is_sha256(
            candidate_artifact_sha256
        ):
            raise SplitPurgeError("split_purge_candidate_artifact_hash_invalid")
        if issue_time in seen:
            raise SplitPurgeError("split_purge_duplicate_issue_assignment")
        seen.add(issue_time)
        target_start = _canonical_utc_second(raw.get("target_start_utc"), "target_start_utc")
        target_end = _canonical_utc_second(
            raw.get("target_end_exclusive_utc"), "target_end_exclusive_utc",
        )
        issue_dt = datetime.fromisoformat(issue_time.replace("Z", "+00:00"))
        target_start_dt = datetime.fromisoformat(target_start.replace("Z", "+00:00"))
        target_end_dt = datetime.fromisoformat(target_end.replace("Z", "+00:00"))
        if target_start_dt != issue_dt or target_end_dt != issue_dt + timedelta(hours=24):
            raise SplitPurgeError("split_purge_target_window_contract_invalid")

        partition: str | None = None
        periods = (
            ("train", "train_start_utc", "train_end_exclusive_utc"),
            ("calibration", "calibration_start_utc", "validation_start_utc"),
            ("validation", "validation_start_utc", "test_start_utc"),
            ("test", "test_start_utc", "test_end_exclusive_utc"),
        )
        for name, start_key, end_key in periods:
            if parsed_cutoffs[start_key] <= issue_dt < parsed_cutoffs[end_key]:
                partition = name
                break
        if partition is None:
            raise SplitPurgeError("split_purge_issue_outside_frozen_periods")

        crossing_boundaries = [
            boundary_name
            for boundary_name, cutoff_key in BOUNDARIES
            if issue_dt < parsed_cutoffs[cutoff_key] < target_end_dt
        ]
        if len(crossing_boundaries) > 1:
            raise SplitPurgeError("split_purge_target_crosses_multiple_boundaries")
        purge_reason = None
        if crossing_boundaries:
            partition = "purged"
            purge_reason = f"target_window_crosses_{crossing_boundaries[0]}"

        groups.append({
            "issue_time_utc": issue_time,
            "feature_snapshot_id": snapshot_id,
            "candidate_manifest_sha256": candidate_manifest_sha256,
            "candidate_artifact_sha256": candidate_artifact_sha256,
            "partition": partition,
            "target_start_utc": target_start,
            "target_end_exclusive_utc": target_end,
            "purge_reason_code": purge_reason,
        })

    if not groups:
        raise SplitPurgeError("split_purge_issue_inventory_empty")
    groups.sort(key=lambda item: item["issue_time_utc"])
    partition_group_counts = {
        name: sum(group["partition"] == name for group in groups)
        for name in ("train", "calibration", "validation", "test")
    }
    if any(
        count < minimum_issue_groups_per_partition
        for count in partition_group_counts.values()
    ):
        raise SplitPurgeError("split_purge_minimum_issue_group_support_failed")
    assignments = [
        {
            "issue_time_utc": group["issue_time_utc"],
            "feature_snapshot_id": group["feature_snapshot_id"],
            "partition": group["partition"],
        }
        for group in groups
    ]
    candidate_issue_inventory = [
        {
            "issue_time_utc": group["issue_time_utc"],
            "feature_snapshot_id": group["feature_snapshot_id"],
            "candidate_manifest_sha256": group["candidate_manifest_sha256"],
            "candidate_artifact_sha256": group["candidate_artifact_sha256"],
        }
        for group in groups
    ]
    candidate_manifest_sha256_values = sorted({
        group["candidate_manifest_sha256"] for group in groups
    })
    candidate_artifact_sha256_values = sorted({
        group["candidate_artifact_sha256"] for group in groups
    })
    purged_issue_groups = [
        {
            "issue_time_utc": group["issue_time_utc"],
            "feature_snapshot_id": group["feature_snapshot_id"],
            "target_start_utc": group["target_start_utc"],
            "target_end_exclusive_utc": group["target_end_exclusive_utc"],
            "purge_reason_code": group["purge_reason_code"],
        }
        for group in groups if group["partition"] == "purged"
    ]
    feature_contract_id = contracts.COMBINED_FEATURE_CONTRACT_ID
    feature_contract_sha256 = contracts.COMBINED_FEATURE_CONTRACT_SHA256
    membership_sha256 = _domain_hash(MEMBERSHIP_DOMAIN, {
        "feature_contract_id": feature_contract_id,
        "feature_contract_sha256": feature_contract_sha256,
        "assignments": assignments,
    })
    purge_sha256 = _domain_hash(PURGE_DOMAIN, {
        "feature_contract_id": feature_contract_id,
        "feature_contract_sha256": feature_contract_sha256,
        "split_cutoffs_utc": cutoffs,
        "purged_issue_groups": purged_issue_groups,
    })
    result = {
        "schema_version": 1,
        "status": "computed",
        "verifier_id": "wildfire_combined_v3_split_purge_verifier",
        "verifier_code_sha256": VERIFIER_CODE_SHA256,
        "feature_contract_id": feature_contract_id,
        "feature_contract_sha256": feature_contract_sha256,
        "split_cutoffs_utc": cutoffs,
        "minimum_issue_groups_per_partition": minimum_issue_groups_per_partition,
        "partition_issue_group_counts": partition_group_counts,
        "evaluation_policy_sha256": evaluation_policy_sha256,
        "cohort_binding_contract_sha256": cohort_binding_contract_sha256,
        "candidate_issue_inventory": candidate_issue_inventory,
        "complete_candidate_issue_inventory_sha256": _domain_hash(
            INVENTORY_DOMAIN, candidate_issue_inventory,
        ),
        "candidate_manifest_sha256_values": candidate_manifest_sha256_values,
        "candidate_artifact_sha256_values": candidate_artifact_sha256_values,
        "assignments": assignments,
        "purged_issue_groups": purged_issue_groups,
        "issue_time_partition_membership_sha256": membership_sha256,
        "purge_result_sha256": purge_sha256,
        "writes_performed": False,
        "provider_requests_performed": False,
        "training_invoked": False,
        "scoring_invoked": False,
    }
    result["result_sha256"] = _domain_hash(RESULT_DOMAIN, result)
    return result

