"""Fail-closed structural binding for v3 candidate/label crosswalks.

This offline module binds a cohort-local crosswalk to the current immutable
candidate inventory. Its output is only ``computed``: it does not authenticate
sources, verify settled-label/maturity/opportunity proofs, or authorize fitting.
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence


ROOT = Path(__file__).resolve().parent
COHORT_BINDING_PATH = ROOT / "contracts" / "wildfire_combined_v3_cohort_binding_v1.json"
CROSSWALK_DOMAIN = b"wildfire-combined-v3-candidate-label-crosswalk-v1\n"
RESULT_DOMAIN = b"wildfire-combined-v3-candidate-label-crosswalk-result-v1\n"
VERIFIER_ID = "wildfire_combined_v3_candidate_label_crosswalk_validator"
VERIFIER_CODE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
MAX_CROSSWALK_JSON_BYTES = 4 * 1024 * 1024
MAX_COHORT_CONTRACT_BYTES = 2 * 1024 * 1024
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
UTC_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\Z")


class CandidateLabelCrosswalkError(ValueError):
    """Stable structural crosswalk validation failure."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise CandidateLabelCrosswalkError("candidate_label_crosswalk_not_canonical") from error


def _domain_hash(domain: bytes, value: Any) -> str:
    return hashlib.sha256(domain + _canonical_json(value)).hexdigest()


def _strict_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise CandidateLabelCrosswalkError("candidate_label_cohort_duplicate_json_key")
        value[key] = item
    return value


def _load_cohort_contract() -> tuple[dict[str, Any], str]:
    try:
        if COHORT_BINDING_PATH.stat().st_size > MAX_COHORT_CONTRACT_BYTES:
            raise CandidateLabelCrosswalkError("candidate_label_cohort_contract_too_large")
        with COHORT_BINDING_PATH.open("rb") as stream:
            raw = stream.read(MAX_COHORT_CONTRACT_BYTES + 1)
        if len(raw) > MAX_COHORT_CONTRACT_BYTES:
            raise CandidateLabelCrosswalkError("candidate_label_cohort_contract_too_large")
        contract = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_strict_json_object,
        )
    except CandidateLabelCrosswalkError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
        raise CandidateLabelCrosswalkError("candidate_label_cohort_contract_unreadable") from error
    if not isinstance(contract, dict):
        raise CandidateLabelCrosswalkError("candidate_label_cohort_contract_invalid")
    return contract, hashlib.sha256(raw).hexdigest()


def _utc_second(value: Any) -> str:
    if not isinstance(value, str) or UTC_RE.fullmatch(value) is None:
        raise CandidateLabelCrosswalkError("candidate_label_crosswalk_issue_time_invalid")
    from datetime import datetime, timezone

    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError, OverflowError) as error:
        raise CandidateLabelCrosswalkError("candidate_label_crosswalk_issue_time_invalid") from error
    return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")


def _string(value: Any, field: str, *, safe_id: bool = False) -> str:
    if not isinstance(value, str) or not value.strip() or value.strip() != value:
        raise CandidateLabelCrosswalkError(f"candidate_label_crosswalk_{field}_invalid")
    if safe_id and SAFE_ID_RE.fullmatch(value) is None:
        raise CandidateLabelCrosswalkError(f"candidate_label_crosswalk_{field}_invalid")
    return value


def _sha256(value: Any, field: str) -> str:
    if not isinstance(value, str) or SHA256_RE.fullmatch(value) is None:
        raise CandidateLabelCrosswalkError(f"candidate_label_crosswalk_{field}_invalid")
    return value


def _verify_local_inventory(
    contract: Mapping[str, Any],
) -> dict[str, Any]:
    pins = contract.get("trusted_verifiers")
    inventory_pin = pins.get("candidate_issue_inventory_verifier") if isinstance(pins, dict) else None
    if (
        not isinstance(inventory_pin, dict)
        or inventory_pin.get("code_path") != "wildfire_combined_v3_candidate_inventory.py"
        or not isinstance(inventory_pin.get("code_sha256"), str)
        or SHA256_RE.fullmatch(inventory_pin["code_sha256"]) is None
    ):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_pin_invalid")
    try:
        inventory_path = (ROOT / inventory_pin["code_path"]).resolve(strict=True)
        if (
            not inventory_path.is_relative_to(ROOT.resolve(strict=True))
            or not inventory_path.is_file()
            or hashlib.sha256(inventory_path.read_bytes()).hexdigest()
            != inventory_pin["code_sha256"]
        ):
            raise CandidateLabelCrosswalkError("candidate_label_inventory_code_hash_mismatch")
    except CandidateLabelCrosswalkError:
        raise
    except OSError as error:
        raise CandidateLabelCrosswalkError("candidate_label_inventory_code_unreadable") from error
    previous_dont_write_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        from wildfire_combined_v3_candidate_inventory import (
            INVENTORY_DOMAIN,
            RESULT_DOMAIN as INVENTORY_RESULT_DOMAIN,
            VERIFIER_ID as INVENTORY_VERIFIER_ID,
            scan_local_candidate_inventory,
        )

        receipt = scan_local_candidate_inventory()
    except Exception as error:
        raise CandidateLabelCrosswalkError("candidate_label_inventory_unavailable") from error
    finally:
        sys.dont_write_bytecode = previous_dont_write_bytecode
    if (
        receipt.get("status") != "computed"
        or receipt.get("verifier_id") != INVENTORY_VERIFIER_ID
        or receipt.get("verifier_id") != inventory_pin.get("verifier_id")
        or receipt.get("verifier_code_sha256") != inventory_pin.get("code_sha256")
        or receipt.get("candidate_root") != "data/wildfire_refresh/operational_candidates_v3"
        or receipt.get("complete_local_root_scan") is not True
        or receipt.get("source_evidence_reverified") is not False
        or receipt.get("manifest_authentication") != "unsigned_local_self_consistency_only"
        or receipt.get("writes_performed") is not False
        or receipt.get("provider_requests_performed") is not False
        or receipt.get("network_requests_performed") is not False
        or receipt.get("training_invoked") is not False
        or receipt.get("scoring_invoked") is not False
    ):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_receipt_not_usable")
    groups = receipt.get("candidate_issue_groups")
    if not isinstance(groups, list) or not groups:
        raise CandidateLabelCrosswalkError("candidate_label_inventory_groups_invalid")
    if any(not isinstance(group, Mapping) for group in groups):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_group_invalid")
    row_counts = [group.get("row_count") for group in groups]
    manifest_bytes = [group.get("manifest_bytes") for group in groups]
    artifact_bytes = [group.get("artifact_bytes") for group in groups]
    manifest_hashes = [group.get("candidate_manifest_sha256") for group in groups]
    artifact_hashes = [group.get("candidate_artifact_sha256") for group in groups]
    if (
        any(type(value) is not int or value <= 0 for value in row_counts)
        or any(type(value) is not int or value <= 0 for value in manifest_bytes)
        or any(type(value) is not int or value <= 0 for value in artifact_bytes)
        or any(not isinstance(value, str) or SHA256_RE.fullmatch(value) is None
               for value in manifest_hashes + artifact_hashes)
        or type(receipt.get("candidate_bundle_count")) is not int
        or type(receipt.get("candidate_row_count")) is not int
        or type(receipt.get("candidate_rows_verified")) is not int
        or type(receipt.get("manifest_bytes_read")) is not int
        or type(receipt.get("candidate_artifact_bytes_verified")) is not int
        or receipt.get("candidate_bundle_count") != len(groups)
        or receipt.get("candidate_row_count") != sum(row_counts)
        or receipt.get("candidate_rows_verified") != sum(row_counts)
        or receipt.get("manifest_bytes_read") != sum(manifest_bytes)
        or receipt.get("candidate_artifact_bytes_verified") != sum(artifact_bytes)
        or receipt.get("candidate_manifest_sha256_values") != sorted(manifest_hashes)
        or receipt.get("candidate_artifact_sha256_values") != sorted(artifact_hashes)
    ):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_summary_mismatch")
    if _domain_hash(INVENTORY_DOMAIN, groups) != receipt.get("candidate_issue_inventory_sha256"):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_digest_mismatch")
    payload = dict(receipt)
    claimed_result_hash = payload.pop("result_sha256", None)
    if (
        not isinstance(claimed_result_hash, str)
        or _domain_hash(INVENTORY_RESULT_DOMAIN, payload) != claimed_result_hash
    ):
        raise CandidateLabelCrosswalkError("candidate_label_inventory_result_hash_invalid")
    return receipt


def _validate_candidate_label_crosswalk_payload(
    payload: Mapping[str, Any],
    crosswalk_artifact_sha256: str,
) -> dict[str, Any]:
    """Bind parsed crosswalk entries to the freshly scanned candidate inventory.

    The result is deliberately never ``verified``. Source authenticity,
    expected-cohort completeness, label maturity, positive evidence, and
    negative opportunity remain separate pinned-verifier responsibilities.
    """
    try:
        contract, contract_sha256 = _load_cohort_contract()
        adapter_pin = contract.get("candidate_label_crosswalk_adapter")
        current_code_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        if (
            not isinstance(adapter_pin, dict)
            or adapter_pin.get("verifier_id") != VERIFIER_ID
            or adapter_pin.get("code_path") != Path(__file__).name
            or current_code_sha256 != VERIFIER_CODE_SHA256
            or adapter_pin.get("code_sha256") != VERIFIER_CODE_SHA256
            or not isinstance(adapter_pin.get("activation"), str)
            or not adapter_pin.get("activation")
        ):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_adapter_pin_invalid")
        inventory = _verify_local_inventory(contract)
        crosswalk_contract = contract.get("candidate_label_crosswalk")
        fields = (
            crosswalk_contract.get("crosswalk_entry_fields")
            if isinstance(crosswalk_contract, dict) else None
        )
        if (
            not isinstance(fields, list)
            or any(not isinstance(field, str) for field in fields)
            or len(fields) != len(set(fields))
        ):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_contract_fields_invalid")
        if (
            not isinstance(payload, Mapping)
            or set(payload) != {"schema_version", "entries"}
            or type(payload.get("schema_version")) is not int
            or payload.get("schema_version") != 1
        ):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_payload_invalid")
        entries = payload.get("entries")
        if not isinstance(entries, Sequence) or isinstance(entries, (str, bytes, bytearray)):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_entries_invalid")

        groups = inventory["candidate_issue_groups"]
        if len(entries) != len(groups):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_coverage_mismatch")
        group_by_key: dict[tuple[str, str], Mapping[str, Any]] = {}
        for group in groups:
            if not isinstance(group, Mapping):
                raise CandidateLabelCrosswalkError("candidate_label_inventory_group_invalid")
            key = (
                _utc_second(group.get("issue_time_utc")),
                _string(group.get("source_vintage_id"), "source_vintage_id"),
            )
            if key in group_by_key:
                raise CandidateLabelCrosswalkError("candidate_label_inventory_key_duplicate")
            group_by_key[key] = group

        normalized: list[dict[str, str]] = []
        seen_keys: set[tuple[str, str]] = set()
        seen_candidate_tuples: set[tuple[str, str, str, str]] = set()
        previous_key: tuple[str, str] | None = None
        for raw in entries:
            if not isinstance(raw, Mapping) or set(raw) != set(fields):
                raise CandidateLabelCrosswalkError("candidate_label_crosswalk_entry_shape_invalid")
            entry = {field: raw[field] for field in fields}
            entry["issue_time_utc"] = _utc_second(entry["issue_time_utc"])
            for name in (
                "source_vintage_id", "source_candidate_id", "outcome_snapshot_id",
                "candidate_id", "feature_snapshot_id",
            ):
                entry[name] = _string(
                    entry[name], name, safe_id=True,
                )
            for name in (
                "source_candidate_manifest_sha256", "source_candidate_artifact_sha256",
                "outcome_manifest_sha256", "outcome_artifact_set_sha256",
                "candidate_manifest_sha256", "candidate_artifact_sha256",
            ):
                entry[name] = _sha256(entry[name], name)

            key = (entry["issue_time_utc"], entry["source_vintage_id"])
            if key in seen_keys or (previous_key is not None and key <= previous_key):
                raise CandidateLabelCrosswalkError("candidate_label_crosswalk_order_or_key_invalid")
            seen_keys.add(key)
            previous_key = key
            group = group_by_key.get(key)
            if group is None:
                raise CandidateLabelCrosswalkError("candidate_label_crosswalk_candidate_missing")
            if (
                entry["candidate_id"] != group.get("candidate_id")
                or entry["feature_snapshot_id"] != group.get("feature_snapshot_id")
                or entry["candidate_manifest_sha256"]
                != group.get("candidate_manifest_sha256")
                or entry["candidate_artifact_sha256"]
                != group.get("candidate_artifact_sha256")
            ):
                raise CandidateLabelCrosswalkError("candidate_label_crosswalk_candidate_pin_mismatch")
            candidate_tuple = (
                entry["candidate_id"], entry["feature_snapshot_id"],
                entry["candidate_manifest_sha256"], entry["candidate_artifact_sha256"],
            )
            if candidate_tuple in seen_candidate_tuples:
                raise CandidateLabelCrosswalkError("candidate_label_crosswalk_candidate_reused")
            seen_candidate_tuples.add(candidate_tuple)
            normalized.append(entry)

        crosswalk_hash = _domain_hash(CROSSWALK_DOMAIN, normalized)
        result: dict[str, Any] = {
            "schema_version": 1,
            "status": "computed",
            "verifier_id": VERIFIER_ID,
            "verifier_code_sha256": VERIFIER_CODE_SHA256,
            "cohort_binding_contract_sha256": contract_sha256,
            "crosswalk_artifact_sha256": crosswalk_artifact_sha256,
            "crosswalk_manifest_binding_validated": False,
            "candidate_inventory_result_sha256": inventory["result_sha256"],
            "candidate_issue_inventory_sha256": inventory["candidate_issue_inventory_sha256"],
            "crosswalk_entry_count": len(normalized),
            "candidate_label_crosswalk_sha256": crosswalk_hash,
            "candidate_label_crosswalk": normalized,
            "source_receipts_validated": False,
            "settled_label_receipts_validated": False,
            "label_rows_and_proofs_validated": False,
            "expected_cohort_completeness_proven": False,
            "training_allowed": False,
            "scoring_allowed": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        }
        result["result_sha256"] = _domain_hash(RESULT_DOMAIN, result)
        return result
    except CandidateLabelCrosswalkError as error:
        return _blocked_result(error.code)
    except Exception as error:
        return _blocked_result(
            f"candidate_label_crosswalk_unexpected_failure:{type(error).__name__}"
        )


def _blocked_result(code: str) -> dict[str, Any]:
    return {
            "schema_version": 1,
            "status": "blocked",
            "verifier_id": VERIFIER_ID,
            "verifier_code_sha256": VERIFIER_CODE_SHA256,
            "blockers": [code],
            "source_receipts_validated": False,
            "settled_label_receipts_validated": False,
            "label_rows_and_proofs_validated": False,
            "expected_cohort_completeness_proven": False,
            "training_allowed": False,
            "scoring_allowed": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        }


def validate_candidate_label_crosswalk(
    raw_crosswalk_bytes: bytes,
    expected_sha256: str,
) -> dict[str, Any]:
    """Parse, hash-check, and structurally bind an immutable crosswalk file."""
    try:
        if not isinstance(raw_crosswalk_bytes, bytes):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_bytes_invalid")
        if not 0 < len(raw_crosswalk_bytes) <= MAX_CROSSWALK_JSON_BYTES:
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_size_invalid")
        expected_sha256 = _sha256(expected_sha256, "artifact_sha256")
        actual_sha256 = hashlib.sha256(raw_crosswalk_bytes).hexdigest()
        if actual_sha256 != expected_sha256:
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_artifact_hash_mismatch")
        try:
            payload = json.loads(
                raw_crosswalk_bytes.decode("utf-8"),
                object_pairs_hook=_strict_json_object,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
            if isinstance(error, CandidateLabelCrosswalkError):
                raise error
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_json_invalid") from error
        if not isinstance(payload, Mapping):
            raise CandidateLabelCrosswalkError("candidate_label_crosswalk_payload_invalid")
        return _validate_candidate_label_crosswalk_payload(payload, actual_sha256)
    except CandidateLabelCrosswalkError as error:
        return _blocked_result(error.code)
    except Exception as error:
        return _blocked_result(
            f"candidate_label_crosswalk_unexpected_failure:{type(error).__name__}"
        )
