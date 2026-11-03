"""Offline integrity diagnostics for combined-v3 settled-label bundles.

This module validates manifest pins, copied v1 source-artifact hashes, and the
candidate-label crosswalk structure. It does not decode Parquet rows or prove
provider maturity, positive observations, negative observation opportunity,
source authenticity, or cohort completeness. Its result is always untrusted.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from pathlib import Path, PurePosixPath
from typing import Any, Callable


ROOT = Path(__file__).resolve().parent
CONTRACT_ROOT = ROOT / "contracts"
FEATURE_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v3_combined.json"
LABEL_PATH = CONTRACT_ROOT / "firms_matured_cell_window_event_24h_v1.json"
COHORT_PATH = CONTRACT_ROOT / "wildfire_combined_v3_cohort_binding_v1.json"
POLICY_PATH = CONTRACT_ROOT / "operational_wildfire_evaluation_policy_v3.json"
LABEL_BUNDLE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_settled_labels_v3"
SOURCE_LABEL_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_settled_labels"

VERIFIER_ID = "wildfire_combined_v3_settled_label_verifier"
RESULT_DOMAIN = b"wildfire-combined-v3-settled-label-diagnostic-v1\n"
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
MAX_BUNDLE_ENTRIES = 2048
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_CROSSWALK_BYTES = 4 * 1024 * 1024
MAX_PROOF_MANIFEST_BYTES = 2 * 1024 * 1024
MAX_ARTIFACT_BYTES = 4 * 1024 * 1024 * 1024
MAX_BUNDLE_BYTES = 4 * 1024 * 1024 * 1024
MAX_SOURCE_BUNDLE_BYTES = 4 * 1024 * 1024 * 1024
MAX_LABEL_SCAN_BYTES = 8 * 1024 * 1024 * 1024
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)

SOURCE_ROLE_FILENAMES = {
    "settled_labels": "settled_labels.parquet",
    "maturity_proof_manifest": "maturity_proof_manifest.json",
    "maturity_proofs": "maturity_proofs.parquet",
    "opportunity_proofs": "opportunity_proofs.parquet",
    "positive_proofs": "positive_proofs.parquet",
}
ALL_ARTIFACT_FILENAMES = {
    **SOURCE_ROLE_FILENAMES,
    "candidate_label_crosswalk": "candidate_label_crosswalk.json",
}


class SettledLabelVerificationError(ValueError):
    """Stable diagnostic failure code for a local label bundle."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SettledLabelVerificationError("duplicate_json_key")
        result[key] = value
    return result


def _canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, allow_nan=False, sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise SettledLabelVerificationError("result_not_canonical_json") from error


def _result_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(RESULT_DOMAIN + _canonical_json(payload)).hexdigest()


def _is_reparse(info: os.stat_result) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE
    )


def _signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns)


def _scan_bytes_remaining(read_tracker: dict[str, Any] | None) -> int | None:
    if read_tracker is None:
        return None
    consumed = read_tracker.get("bytes_read")
    if type(consumed) is not int or consumed < 0 or consumed > MAX_LABEL_SCAN_BYTES:
        raise SettledLabelVerificationError("settled_label_scan_byte_budget_exceeded")
    return MAX_LABEL_SCAN_BYTES - consumed


def _confined_file(path: Path, base: Path) -> Path:
    try:
        root_info = ROOT.lstat()
        if _is_reparse(root_info) or not stat.S_ISDIR(root_info.st_mode):
            raise SettledLabelVerificationError("bundle_root_unsafe")
        root_absolute = Path(os.path.abspath(ROOT))
        base_absolute = Path(os.path.abspath(base))
        absolute = Path(os.path.abspath(path))
        base_relative = base_absolute.relative_to(root_absolute)
        relative = absolute.relative_to(base_absolute)
        current = ROOT
        for part in base_relative.parts:
            current = current / part
            info = current.lstat()
            if _is_reparse(info):
                raise SettledLabelVerificationError("bundle_reparse_point_forbidden")
        current = base
        for part in relative.parts:
            current = current / part
            info = current.lstat()
            if _is_reparse(info):
                raise SettledLabelVerificationError("bundle_reparse_point_forbidden")
        resolved_base = base.resolve(strict=True)
        resolved = absolute.resolve(strict=True)
        if (not resolved.is_relative_to(resolved_base) or resolved == resolved_base
                or not resolved.is_file()):
            raise SettledLabelVerificationError("bundle_artifact_path_invalid")
        return resolved
    except SettledLabelVerificationError:
        raise
    except (OSError, ValueError, RuntimeError) as error:
        raise SettledLabelVerificationError("bundle_artifact_path_invalid") from error


def _read_file(
    path: Path, base: Path, maximum: int,
    read_tracker: dict[str, bool] | None = None,
) -> tuple[bytes, str]:
    resolved = _confined_file(path, base)
    try:
        with resolved.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if _confined_file(path, base) != resolved:
                raise SettledLabelVerificationError("bundle_file_path_changed_on_open")
            if _signature(before) != _signature(resolved.stat()):
                raise SettledLabelVerificationError("bundle_file_identity_changed_on_open")
            if read_tracker is not None:
                remaining = _scan_bytes_remaining(read_tracker)
                if remaining is not None and before.st_size > remaining:
                    raise SettledLabelVerificationError(
                        "settled_label_scan_byte_budget_exceeded"
                    )
            if before.st_size > maximum:
                raise SettledLabelVerificationError("bundle_json_oversize")
            raw = stream.read(before.st_size)
            after = os.fstat(stream.fileno())
            if read_tracker is not None:
                tracker_key = (
                    "manifest_read" if resolved.name == "manifest.json"
                    else "artifact_bytes_read"
                )
                read_tracker[tracker_key] = True
                read_tracker["bytes_read"] += len(raw)
        path_after = resolved.stat()
        if _confined_file(path, base) != resolved:
            raise SettledLabelVerificationError("bundle_file_path_changed_while_reading")
    except SettledLabelVerificationError:
        raise
    except OSError as error:
        raise SettledLabelVerificationError("bundle_file_unreadable") from error
    if (len(raw) > maximum or len(raw) != before.st_size
            or _signature(before) != _signature(after)
            or _signature(after) != _signature(path_after)):
        raise SettledLabelVerificationError("bundle_file_changed_or_oversize")
    return raw, hashlib.sha256(raw).hexdigest()


def _hash_file(
    path: Path, base: Path, maximum: int,
    read_tracker: dict[str, bool] | None = None,
) -> tuple[str, int]:
    resolved = _confined_file(path, base)
    digest = hashlib.sha256()
    byte_count = 0
    try:
        with resolved.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if _confined_file(path, base) != resolved:
                raise SettledLabelVerificationError("bundle_file_path_changed_on_open")
            if _signature(before) != _signature(resolved.stat()):
                raise SettledLabelVerificationError("bundle_file_identity_changed_on_open")
            remaining = _scan_bytes_remaining(read_tracker)
            if remaining is not None and before.st_size > remaining:
                raise SettledLabelVerificationError(
                    "settled_label_scan_byte_budget_exceeded"
                )
            if before.st_size > maximum:
                raise SettledLabelVerificationError("bundle_artifact_oversize")
            while byte_count < before.st_size:
                read_size = min(1024 * 1024, before.st_size - byte_count)
                chunk = stream.read(read_size)
                if not chunk:
                    break
                byte_count += len(chunk)
                if byte_count > maximum:
                    raise SettledLabelVerificationError("bundle_artifact_oversize")
                if read_tracker is not None:
                    if byte_count > remaining:
                        raise SettledLabelVerificationError(
                            "settled_label_scan_byte_budget_exceeded"
                        )
                    read_tracker["bytes_read"] += len(chunk)
                    read_tracker["artifact_bytes_read"] = True
                digest.update(chunk)
            after = os.fstat(stream.fileno())
        path_after = resolved.stat()
        if _confined_file(path, base) != resolved:
            raise SettledLabelVerificationError("bundle_file_path_changed_while_reading")
    except SettledLabelVerificationError:
        raise
    except OSError as error:
        raise SettledLabelVerificationError("bundle_artifact_unreadable") from error
    if (byte_count != before.st_size or _signature(before) != _signature(after)
            or _signature(after) != _signature(path_after)):
        raise SettledLabelVerificationError("bundle_artifact_changed_while_reading")
    return digest.hexdigest(), byte_count


def _read_json(
    path: Path, base: Path, maximum: int,
    read_tracker: dict[str, bool] | None = None,
) -> tuple[dict[str, Any], str, bytes]:
    raw, digest = _read_file(path, base, maximum, read_tracker)
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    except (UnicodeError, json.JSONDecodeError, RecursionError,
            SettledLabelVerificationError) as error:
        if isinstance(error, SettledLabelVerificationError):
            raise
        raise SettledLabelVerificationError("bundle_json_invalid") from error
    if not isinstance(value, dict):
        raise SettledLabelVerificationError("bundle_json_object_required")
    return value, digest, raw


def _read_contract(path: Path) -> tuple[dict[str, Any], str]:
    value, digest, _ = _read_json(path, CONTRACT_ROOT, MAX_MANIFEST_BYTES)
    return value, digest


def _valid_sha(value: Any) -> bool:
    return isinstance(value, str) and SHA256_RE.fullmatch(value) is not None


def _contract_context(expected_hashes: Any) -> tuple[dict[str, Any], dict[str, str]]:
    if not isinstance(expected_hashes, dict):
        raise SettledLabelVerificationError("expected_contract_hashes_invalid")
    contracts: dict[str, Any] = {}
    hashes: dict[str, str] = {}
    for name, path in (
        ("feature", FEATURE_PATH), ("label", LABEL_PATH),
        ("cohort", COHORT_PATH), ("policy", POLICY_PATH),
    ):
        contracts[name], hashes[name] = _read_contract(path)
    if any(expected_hashes.get(name) != digest for name, digest in hashes.items()):
        raise SettledLabelVerificationError("contract_hash_changed_since_preflight")
    feature, label, cohort, policy = (
        contracts["feature"], contracts["label"], contracts["cohort"],
        contracts["policy"],
    )
    if (feature.get("contract_id") != "wildfire_operational_forecast_24h_v3_combined"
            or label.get("contract_id") != "firms_matured_cell_window_event_24h_v1"
            or cohort.get("contract_id")
            != "wildfire_combined_v3_candidate_label_cohort_binding_v1"
            or policy.get("policy_id") != "operational_wildfire_evaluation_policy_v3"):
        raise SettledLabelVerificationError("contract_identity_invalid")
    feature_target = feature.get("target")
    cohort_pins = cohort.get("contracts")
    if (not isinstance(feature_target, dict)
            or feature_target.get("label_contract_id") != label.get("contract_id")
            or feature_target.get("label_contract_sha256") != hashes["label"]
            or not isinstance(cohort_pins, dict)
            or cohort_pins.get("feature_contract_sha256") != hashes["feature"]
            or cohort_pins.get("label_semantics_contract_sha256") != hashes["label"]
            or cohort_pins.get("evaluation_policy_sha256") != hashes["policy"]
            or policy.get("feature_contract_sha256") != hashes["feature"]
            or policy.get("label_contract_sha256") != hashes["label"]):
        raise SettledLabelVerificationError("contract_pin_mismatch")
    return contracts, hashes


def _parse_artifact_records(
    manifest: dict[str, Any], expected_artifacts: dict[str, str],
) -> dict[str, dict[str, Any]]:
    records = manifest.get("artifacts")
    if not isinstance(records, list) or len(records) != len(expected_artifacts):
        raise SettledLabelVerificationError("bundle_artifact_inventory_invalid")
    by_role: dict[str, dict[str, Any]] = {}
    paths: set[str] = set()
    for record in records:
        if not isinstance(record, dict):
            raise SettledLabelVerificationError("bundle_artifact_record_invalid")
        role, relative, digest, size = (
            record.get("role"), record.get("path"), record.get("sha256"),
            record.get("bytes"),
        )
        if (not isinstance(role, str) or role not in expected_artifacts
                or relative != expected_artifacts.get(role)
                or relative in paths or not _valid_sha(digest)
                or type(size) is not int or size <= 0 or size > MAX_ARTIFACT_BYTES):
            raise SettledLabelVerificationError("bundle_artifact_record_invalid")
        if "rows" in record and (type(record["rows"]) is not int or record["rows"] < 0):
            raise SettledLabelVerificationError("bundle_artifact_row_count_invalid")
        by_role[role] = record
        paths.add(relative)
    if set(by_role) != set(expected_artifacts):
        raise SettledLabelVerificationError("bundle_artifact_roles_incomplete")
    return by_role


def _verify_original_source_bundle(
    source_bundle_id: Any,
    source_manifest_sha256: Any,
    source_hashes: Any,
    label_contract: dict[str, Any],
    label_contract_sha256: str,
    read_tracker: dict[str, bool],
) -> dict[str, Any]:
    if (not isinstance(source_bundle_id, str)
            or SAFE_ID_RE.fullmatch(source_bundle_id) is None
            or not _valid_sha(source_manifest_sha256)
            or not isinstance(source_hashes, dict)
            or set(source_hashes) != set(SOURCE_ROLE_FILENAMES)
            or any(not _valid_sha(value) for value in source_hashes.values())):
        raise SettledLabelVerificationError("source_label_pins_invalid")
    source_dir = SOURCE_LABEL_ROOT / source_bundle_id
    manifest, actual_manifest_hash, _ = _read_json(
        source_dir / "manifest.json", SOURCE_LABEL_ROOT, MAX_MANIFEST_BYTES,
        read_tracker,
    )
    if actual_manifest_hash != source_manifest_sha256:
        raise SettledLabelVerificationError("source_label_manifest_hash_mismatch")
    if (manifest.get("bundle_id") != source_bundle_id
            or manifest.get("label_contract_id") != label_contract.get("contract_id")
            or manifest.get("label_contract_sha256") != label_contract_sha256
            or manifest.get("status") != "complete"
            or manifest.get("labels_assigned") is not True):
        raise SettledLabelVerificationError("source_label_manifest_identity_invalid")
    records = _parse_artifact_records(manifest, SOURCE_ROLE_FILENAMES)
    declared_total_bytes = sum(record["bytes"] for record in records.values())
    if declared_total_bytes > MAX_SOURCE_BUNDLE_BYTES:
        raise SettledLabelVerificationError("source_label_bundle_size_limit_reached")
    total_bytes = 0
    for role, relative in SOURCE_ROLE_FILENAMES.items():
        record = records[role]
        if source_hashes.get(role) != record.get("sha256"):
            raise SettledLabelVerificationError("source_label_manifest_artifact_pin_mismatch")
        remaining_bytes = MAX_SOURCE_BUNDLE_BYTES - total_bytes
        digest, size = _hash_file(
            source_dir / relative, source_dir,
            min(MAX_ARTIFACT_BYTES, remaining_bytes), read_tracker,
        )
        total_bytes += size
        if digest != record.get("sha256") or size != record.get("bytes"):
            raise SettledLabelVerificationError("source_label_artifact_integrity_failed")
    if total_bytes > MAX_SOURCE_BUNDLE_BYTES:
        raise SettledLabelVerificationError("source_label_bundle_size_limit_reached")
    return {
        "source_label_bundle_id": source_bundle_id,
        "source_label_manifest_sha256": actual_manifest_hash,
        "source_label_artifact_sha256_by_role": dict(source_hashes),
        "source_label_artifact_bytes_verified": total_bytes,
    }


def _verify_bundle(
    bundle_dir: Path,
    contracts: dict[str, Any],
    hashes: dict[str, str],
    verifier_code_sha256: str,
    crosswalk_validator: Callable[[bytes, str], dict[str, Any]] | None,
    read_tracker: dict[str, bool],
) -> dict[str, Any]:
    cohort = contracts["cohort"]
    layout = cohort.get("bundle_layout")
    expected_artifacts = layout.get("artifacts") if isinstance(layout, dict) else None
    if (not isinstance(expected_artifacts, dict)
            or expected_artifacts != ALL_ARTIFACT_FILENAMES):
        raise SettledLabelVerificationError("bundle_layout_contract_invalid")
    manifest, manifest_sha256, _ = _read_json(
        bundle_dir / "manifest.json", LABEL_BUNDLE_ROOT, MAX_MANIFEST_BYTES,
        read_tracker,
    )
    read_tracker["manifest_read"] = True
    required_pins = layout.get("manifest_required_pins")
    if (not isinstance(required_pins, list)
            or any(not isinstance(name, str) for name in required_pins)
            or any(name not in manifest for name in required_pins)):
        raise SettledLabelVerificationError("bundle_manifest_pins_missing")
    if (manifest.get("schema_version") != 1
            or manifest.get("bundle_id") != bundle_dir.name
            or manifest.get("status") != "complete"
            or manifest.get("labels_assigned") is not True
            or manifest.get("training_ready") is not False):
        raise SettledLabelVerificationError("bundle_manifest_lifecycle_invalid")
    expected_pins = {
        "feature_contract_id": contracts["feature"].get("contract_id"),
        "feature_contract_sha256": hashes["feature"],
        "label_semantics_contract_id": contracts["label"].get("contract_id"),
        "label_semantics_contract_sha256": hashes["label"],
        "cohort_binding_contract_id": cohort.get("contract_id"),
        "cohort_binding_contract_sha256": hashes["cohort"],
        "evaluation_policy_id": contracts["policy"].get("policy_id"),
        "evaluation_policy_sha256": hashes["policy"],
    }
    if any(manifest.get(name) != value for name, value in expected_pins.items()):
        raise SettledLabelVerificationError("bundle_contract_pin_mismatch")
    if (not _valid_sha(manifest.get("source_label_verifier_code_sha256"))
            or not _valid_sha(manifest.get("source_label_verifier_result_sha256"))):
        raise SettledLabelVerificationError("source_label_verifier_receipt_pin_invalid")
    records = _parse_artifact_records(manifest, expected_artifacts)
    total_bytes = sum(record["bytes"] for record in records.values())
    if total_bytes > MAX_BUNDLE_BYTES:
        raise SettledLabelVerificationError("bundle_size_limit_reached")

    source_binding = _verify_original_source_bundle(
        manifest.get("source_label_bundle_id"),
        manifest.get("source_label_manifest_sha256"),
        manifest.get("source_label_artifact_sha256_by_role"),
        contracts["label"], hashes["label"],
        read_tracker,
    )
    artifacts: dict[str, dict[str, Any]] = {}
    crosswalk_bytes: bytes | None = None
    observed_bundle_bytes = 0
    for role, relative in expected_artifacts.items():
        record = records[role]
        path = bundle_dir / relative
        remaining_bytes = MAX_BUNDLE_BYTES - observed_bundle_bytes
        if role == "candidate_label_crosswalk":
            raw, digest = _read_file(
                path, bundle_dir, min(MAX_CROSSWALK_BYTES, remaining_bytes),
                read_tracker,
            )
            size = len(raw)
            crosswalk_bytes = raw
        elif role == "maturity_proof_manifest":
            proof_manifest, digest, proof_manifest_bytes = _read_json(
                path, bundle_dir, min(MAX_PROOF_MANIFEST_BYTES, remaining_bytes),
                read_tracker,
            )
            size = len(proof_manifest_bytes)
            if (proof_manifest.get("schema_version") != 1
                    or proof_manifest.get("proof_type") != "settled_label_maturity"
                    or proof_manifest.get("status") != "verified"):
                raise SettledLabelVerificationError("maturity_proof_manifest_claim_invalid")
        else:
            digest, size = _hash_file(
                path, bundle_dir, min(MAX_ARTIFACT_BYTES, remaining_bytes),
                read_tracker,
            )
        observed_bundle_bytes += size
        if digest != record.get("sha256") or size != record.get("bytes"):
            raise SettledLabelVerificationError("bundle_artifact_integrity_failed")
        if role in SOURCE_ROLE_FILENAMES and digest != source_binding[
            "source_label_artifact_sha256_by_role"
        ].get(role):
            raise SettledLabelVerificationError("copied_source_artifact_hash_mismatch")
        artifacts[role] = {
            "path": relative,
            "sha256": digest,
            "bytes_verified": size,
            "claimed_rows": record.get("rows"),
            "parquet_rows_decoded": False,
        }

    if crosswalk_bytes is None:
        raise SettledLabelVerificationError("candidate_label_crosswalk_missing")
    if crosswalk_validator is None:
        crosswalk_result = {
            "status": "blocked",
            "blockers": ["candidate_label_crosswalk_validator_unavailable"],
        }
    else:
        read_tracker["crosswalk_invoked"] = True
        crosswalk_result = crosswalk_validator(
            crosswalk_bytes, records["candidate_label_crosswalk"]["sha256"],
        )
    if (not isinstance(crosswalk_result, dict)
            or crosswalk_result.get("status") != "computed"):
        raise SettledLabelVerificationError("candidate_label_crosswalk_not_computed")
    return {
        "bundle_id": bundle_dir.name,
        "status": "computed_unverified",
        "manifest_sha256": manifest_sha256,
        "manifest_contract_pins_matched": True,
        "source_label_copy_hashes_matched": True,
        "artifacts": artifacts,
        "artifact_bytes_verified": total_bytes,
        "crosswalk_result": crosswalk_result,
        "crosswalk_structure_validated": True,
        "label_rows_validated": False,
        "maturity_rows_validated": False,
        "opportunity_rows_validated": False,
        "positive_rows_validated": False,
        "trusted_maturity_or_opportunity_evidence_verified": False,
        "candidate_label_row_coverage_verified": False,
        "source_label_binding": source_binding,
        "trust_limitations": [
            "the v3 policy has no approved settled-label proof verifier pin",
            "Parquet labels and proof rows were not decoded or validated",
            "source and expected-cohort completeness are not established",
        ],
    }


def verify_local_settled_label_bundles(
    *,
    expected_verifier_code_sha256: str,
    expected_contract_hashes: dict[str, str],
    crosswalk_validator: Callable[[bytes, str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Hash and bind local settled-label bundle files without reading Parquet rows."""
    result: dict[str, Any] = {
        "schema_version": 1,
        "verifier_id": VERIFIER_ID,
        "verifier_code_sha256": expected_verifier_code_sha256,
        "status": "blocked",
        "root": LABEL_BUNDLE_ROOT.relative_to(ROOT).as_posix(),
        "bundle_count": 0,
        "bundle_scan_truncated": False,
        "bundles": [],
        "contract_hashes": {},
        "blockers": [],
        "integrity_only": True,
        "labels_verified": False,
        "maturity_verified": False,
        "opportunity_verified": False,
        "candidate_label_coverage_verified": False,
        "feature_table_authorized": False,
        "training_authorized": False,
        "scoring_authorized": False,
        "execution": {
            "bundle_manifests_read": False,
            "label_artifact_bytes_read": False,
            "bundle_related_bytes_read": 0,
            "label_rows_read": False,
            "proof_rows_read": False,
            "candidate_label_crosswalk_invoked": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        },
    }
    read_tracker = {
        "manifest_read": False,
        "artifact_bytes_read": False,
        "crosswalk_invoked": False,
        "bytes_read": 0,
    }
    try:
        if not _valid_sha(expected_verifier_code_sha256):
            raise SettledLabelVerificationError("verifier_code_pin_invalid")
        contracts, hashes = _contract_context(expected_contract_hashes)
        result["contract_hashes"] = hashes
        try:
            root_info = LABEL_BUNDLE_ROOT.lstat()
        except FileNotFoundError:
            result["blockers"] = ["settled_label_bundle_root_missing"]
            return _seal(result)
        if (_is_reparse(root_info) or not stat.S_ISDIR(root_info.st_mode)):
            raise SettledLabelVerificationError("settled_label_bundle_root_unsafe")
        with os.scandir(LABEL_BUNDLE_ROOT) as iterator:
            entries = sorted(list(iterator), key=lambda item: item.name)
        if len(entries) > MAX_BUNDLE_ENTRIES:
            raise SettledLabelVerificationError("settled_label_bundle_scan_limit_reached")
        bundle_entries: list[Path] = []
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            if _is_reparse(info):
                raise SettledLabelVerificationError("settled_label_bundle_reparse_entry")
            if stat.S_ISDIR(info.st_mode):
                if SAFE_ID_RE.fullmatch(entry.name) is None:
                    raise SettledLabelVerificationError("settled_label_bundle_id_invalid")
                bundle_entries.append(Path(entry.path))
        if not bundle_entries:
            result["blockers"] = ["settled_label_bundle_missing"]
            return _seal(result)
        if len(bundle_entries) != 1:
            result["bundle_count"] = len(bundle_entries)
            result["bundles_scanned"] = 0
            result["blockers"] = [
                "multiple_settled_label_bundles_require_explicit_selection",
            ]
            return _seal(result)
        bundles: list[dict[str, Any]] = []
        for bundle_dir in bundle_entries:
            try:
                bundle = _verify_bundle(
                    bundle_dir, contracts, hashes, expected_verifier_code_sha256,
                    crosswalk_validator, read_tracker,
                )
                bundles.append(bundle)
            except SettledLabelVerificationError as error:
                bundles.append({
                    "bundle_id": bundle_dir.name,
                    "status": "blocked",
                    "blockers": [error.code],
                })
                if error.code == "settled_label_scan_byte_budget_exceeded":
                    result["bundle_scan_truncated"] = True
                    break
        result["execution"]["bundle_manifests_read"] = read_tracker["manifest_read"]
        result["execution"]["label_artifact_bytes_read"] = read_tracker["artifact_bytes_read"]
        result["execution"]["bundle_related_bytes_read"] = read_tracker["bytes_read"]
        result["execution"]["candidate_label_crosswalk_invoked"] = read_tracker[
            "crosswalk_invoked"
        ]
        result["bundle_count"] = len(bundle_entries)
        result["bundles_scanned"] = len(bundles)
        result["bundles"] = bundles
        if any(item.get("status") != "computed_unverified" for item in bundles):
            result["blockers"] = ["one_or_more_settled_label_bundles_failed_integrity_checks"]
        else:
            result["status"] = "computed_unverified"
            result["blockers"] = [
                "settled_label_rows_and_proofs_not_independently_verified",
                "source_and_cohort_completeness_not_verified",
            ]
        return _seal(result)
    except SettledLabelVerificationError as error:
        result["execution"]["bundle_manifests_read"] = read_tracker["manifest_read"]
        result["execution"]["label_artifact_bytes_read"] = read_tracker["artifact_bytes_read"]
        result["execution"]["bundle_related_bytes_read"] = read_tracker["bytes_read"]
        result["execution"]["candidate_label_crosswalk_invoked"] = read_tracker[
            "crosswalk_invoked"
        ]
        result["blockers"] = [error.code]
        return _seal(result)
    except Exception as error:
        result["execution"]["bundle_manifests_read"] = read_tracker["manifest_read"]
        result["execution"]["label_artifact_bytes_read"] = read_tracker["artifact_bytes_read"]
        result["execution"]["bundle_related_bytes_read"] = read_tracker["bytes_read"]
        result["execution"]["candidate_label_crosswalk_invoked"] = read_tracker[
            "crosswalk_invoked"
        ]
        result["blockers"] = [f"unexpected_failure:{type(error).__name__}"]
        return _seal(result)


def _seal(result: dict[str, Any]) -> dict[str, Any]:
    result = dict(result)
    result.pop("result_sha256", None)
    result["result_sha256"] = _result_hash(result)
    return result
