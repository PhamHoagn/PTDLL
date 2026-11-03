"""Read-only readiness plan for the combined-v3 wildfire training cohort.

This command connects local source-binding and settled-label integrity
diagnostics, candidate inventory, split/purge and contract checks into one
read-only report. It may hash declared label artifact bytes, but never decodes
label/proof Parquet rows, invokes a trainer, scores a model, writes project
artifacts, or promotes a caller claim into trusted evidence. Interpreter
bytecode generation is disabled by the CLI.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
import types
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
CONTRACT_ROOT = ROOT / "contracts"
FEATURE_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v3_combined.json"
POLICY_PATH = CONTRACT_ROOT / "operational_wildfire_evaluation_policy_v3.json"
COHORT_PATH = CONTRACT_ROOT / "wildfire_combined_v3_cohort_binding_v1.json"
LABEL_CONTRACT_PATH = CONTRACT_ROOT / "firms_matured_cell_window_event_24h_v1.json"
LABEL_BUNDLE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_settled_labels_v3"
PLANNER_ID = "wildfire_combined_v3_training_readiness_preflight"
EXPECTED_VERIFIER_PATHS = {
    "source_asof_and_completeness_verifier": (
        "wildfire_combined_v3_source_verifier.py"
    ),
    "settled_label_verifier": "wildfire_combined_v3_settled_label_verifier.py",
    "candidate_issue_inventory_verifier": (
        "wildfire_combined_v3_candidate_inventory.py"
    ),
    "chronological_split_and_target_purge_verifier": (
        "wildfire_combined_v3_split_purge.py"
    ),
    "candidate_label_crosswalk_adapter": (
        "wildfire_combined_v3_candidate_label_crosswalk.py"
    ),
    "trainer_preflight_gate": "wildfire_combined_v3_training_gate.py",
}
EXPECTED_VERIFIER_IDS = {
    "source_asof_and_completeness_verifier": (
        "wildfire_combined_v3_source_asof_completeness_verifier"
    ),
    "settled_label_verifier": "wildfire_combined_v3_settled_label_verifier",
    "candidate_issue_inventory_verifier": (
        "wildfire_combined_v3_local_candidate_inventory_reader"
    ),
    "chronological_split_and_target_purge_verifier": (
        "wildfire_combined_v3_split_purge_verifier"
    ),
    "candidate_label_crosswalk_adapter": (
        "wildfire_combined_v3_candidate_label_crosswalk_validator"
    ),
    "trainer_preflight_gate": "wildfire_combined_v3_trainer_preflight_gate",
}
MAX_CONTRACT_BYTES = 2 * 1024 * 1024
MAX_LABEL_BUNDLE_ENTRIES = 2048
MAX_VERIFIER_CODE_BYTES = 16 * 1024 * 1024
SOURCE_VERIFICATION_RESULT_DOMAIN = b"wildfire-combined-v3-source-verification-v1\n"
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _read_contract(path: Path) -> tuple[dict[str, Any], str]:
    info = path.lstat()
    if (stat.S_ISLNK(info.st_mode)
            or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
            or not stat.S_ISREG(info.st_mode)
            or info.st_size > MAX_CONTRACT_BYTES):
        raise ValueError("contract_path_or_size_invalid")
    try:
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            raw = stream.read(MAX_CONTRACT_BYTES + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = path.stat()
    except OSError as error:
        raise ValueError("contract_unreadable") from error
    if len(raw) > MAX_CONTRACT_BYTES:
        raise ValueError("contract_too_large")
    signature = lambda item: (
        item.st_dev, item.st_ino, item.st_mode, item.st_size, item.st_mtime_ns,
    )
    if (len(raw) != opened_before.st_size
            or signature(opened_before) != signature(opened_after)
            or signature(opened_after) != signature(path_after)):
        raise ValueError("contract_changed_while_reading")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    if not isinstance(value, dict):
        raise ValueError("contract_object_required")
    return value, hashlib.sha256(raw).hexdigest()


def _contract_result() -> tuple[dict[str, Any] | None, dict[str, Any] | None,
                                dict[str, Any] | None, dict[str, str], list[str]]:
    blockers: list[str] = []
    hashes: dict[str, str] = {}
    values: list[dict[str, Any] | None] = []
    for name, path in (
        ("feature", FEATURE_CONTRACT_PATH),
        ("policy", POLICY_PATH),
        ("cohort", COHORT_PATH),
    ):
        try:
            value, digest = _read_contract(path)
            values.append(value)
            hashes[name] = digest
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError,
                RecursionError):
            values.append(None)
            blockers.append(f"{name}_contract_unreadable_or_invalid")
    feature, policy, cohort = values
    try:
        label_contract, label_contract_hash = _read_contract(LABEL_CONTRACT_PATH)
        hashes["label"] = label_contract_hash
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError, RecursionError):
        label_contract = None
        label_contract_hash = None
        blockers.append("label_semantics_contract_unreadable_or_invalid")
    if feature is not None and (
        feature.get("contract_id") != "wildfire_operational_forecast_24h_v3_combined"
        or feature.get("predictor_count") != 26
        or feature.get("status") not in {"design_only", "approved"}
    ):
        blockers.append("feature_contract_identity_or_shape_invalid")
    if (label_contract is not None
            and label_contract.get("contract_id")
            != "firms_matured_cell_window_event_24h_v1"):
        blockers.append("label_semantics_contract_identity_invalid")
    feature_target = feature.get("target") if isinstance(feature, dict) else None
    if (not isinstance(feature_target, dict)
            or feature_target.get("label_contract_id")
            != "firms_matured_cell_window_event_24h_v1"
            or feature_target.get("label_contract_sha256") != label_contract_hash):
        blockers.append("feature_contract_label_pin_mismatch")
    if cohort is not None:
        cohort_contracts = cohort.get("contracts")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("label_semantics_contract_id")
                != "firms_matured_cell_window_event_24h_v1"
                or cohort_contracts.get("label_semantics_contract_sha256")
                != label_contract_hash):
            blockers.append("cohort_label_contract_pin_mismatch")
    if cohort is not None:
        cohort_contracts = cohort.get("contracts")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("feature_contract_id")
                != "wildfire_operational_forecast_24h_v3_combined"
                or cohort_contracts.get("feature_contract_sha256")
                != hashes.get("feature")):
            blockers.append("cohort_feature_contract_pin_mismatch")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("evaluation_policy_id")
                != "operational_wildfire_evaluation_policy_v3"
                or cohort_contracts.get("evaluation_policy_sha256")
                != hashes.get("policy")):
            blockers.append("cohort_evaluation_policy_pin_mismatch")
    if policy is not None and (
        policy.get("label_contract_id") != "firms_matured_cell_window_event_24h_v1"
        or policy.get("label_contract_sha256") != label_contract_hash
    ):
        blockers.append("evaluation_policy_label_contract_pin_mismatch")
    if policy is not None:
        if (policy.get("policy_id") != "operational_wildfire_evaluation_policy_v3"
                or policy.get("feature_contract_id")
                != "wildfire_operational_forecast_24h_v3_combined"
                or policy.get("feature_contract_sha256") != hashes.get("feature")):
            blockers.append("evaluation_policy_feature_pin_mismatch")
        if policy.get("policy_status") != "approved_active":
            blockers.append("evaluation_policy_not_approved_active")
        if policy.get("training_allowed") is not True:
            blockers.append("evaluation_policy_training_not_allowed")
        split = policy.get("split")
        cutoffs = split.get("cutoffs_utc") if isinstance(split, dict) else None
        if not isinstance(cutoffs, dict):
            blockers.append("split_cutoffs_missing")
        elif cutoffs.get("validation_start_utc") is None:
            blockers.append("validation_cutoff_not_frozen")
    if cohort is not None:
        if (cohort.get("contract_id")
                != "wildfire_combined_v3_candidate_label_cohort_binding_v1"
                or cohort.get("status") != "approved_active"):
            blockers.append("cohort_binding_not_approved_active")
        authorization = cohort.get("authorization")
        if not isinstance(authorization, dict) or authorization.get("training_allowed") is not True:
            blockers.append("cohort_training_not_authorized")
        training_gate = cohort.get("training_gate")
        if (not isinstance(training_gate, dict)
                or training_gate.get("trainer_integration_status")
                != "implemented_and_reviewed"):
            blockers.append("v3_trainer_integration_not_reviewed")
    return feature, policy, cohort, hashes, blockers


def _verify_code_record(
    record: Any, key: str,
) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(record, dict):
        return None, f"{key}_pin_missing"
    code_path = record.get("code_path")
    code_hash = record.get("code_sha256")
    verifier_id = record.get("verifier_id")
    if (not isinstance(verifier_id, str) or not verifier_id
            or not isinstance(code_path, str) or not code_path
            or not isinstance(code_hash, str) or SHA256_RE.fullmatch(code_hash) is None):
        return record, f"{key}_not_reviewed_and_pinned"
    if verifier_id != EXPECTED_VERIFIER_IDS.get(key):
        return record, f"{key}_identity_not_authorized_by_preflight"
    if code_path != EXPECTED_VERIFIER_PATHS.get(key):
        return record, f"{key}_path_not_authorized_by_preflight"
    relative = Path(code_path)
    if relative.is_absolute() or ".." in relative.parts:
        return record, f"{key}_path_invalid"
    path = ROOT / relative
    try:
        project_root = ROOT.resolve(strict=True)
        absolute = Path(os.path.abspath(path))
        local = absolute.relative_to(project_root)
        current = project_root
        for part in local.parts:
            current = current / part
            info = current.lstat()
            if (stat.S_ISLNK(info.st_mode)
                    or bool(getattr(info, "st_file_attributes", 0)
                            & REPARSE_POINT_ATTRIBUTE)):
                return record, f"{key}_reparse_point_forbidden"
        resolved = absolute.resolve(strict=True)
        if (not resolved.is_relative_to(project_root)
                or not resolved.is_file()
                or resolved.stat().st_size > MAX_VERIFIER_CODE_BYTES):
            return record, f"{key}_path_invalid"
        if hashlib.sha256(resolved.read_bytes()).hexdigest() != code_hash:
            return record, f"{key}_code_hash_mismatch"
    except OSError:
        return record, f"{key}_code_unavailable"
    return record, None


def _label_bundle_inventory() -> dict[str, Any]:
    result: dict[str, Any] = {
        "root": LABEL_BUNDLE_ROOT.relative_to(ROOT).as_posix(),
        "status": "missing",
        "bundle_count": 0,
        "bundle_manifests_read": False,
        "label_rows_read": False,
        "label_proofs_verified": False,
    }
    try:
        root_info = LABEL_BUNDLE_ROOT.lstat()
        if (stat.S_ISLNK(root_info.st_mode)
                or bool(getattr(root_info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(root_info.st_mode)):
            return {**result, "status": "unsafe_or_not_directory"}
        entries: list[Path] = []
        with os.scandir(LABEL_BUNDLE_ROOT) as iterator:
            for entry in iterator:
                entries.append(Path(entry.path))
                if len(entries) > MAX_LABEL_BUNDLE_ENTRIES:
                    return {
                        **result,
                        "status": "scan_limit_reached",
                        "directory_entries_scanned": len(entries),
                        "directory_entry_limit": MAX_LABEL_BUNDLE_ENTRIES,
                    }
        entries.sort(key=lambda item: item.name)
    except FileNotFoundError:
        return result
    except OSError:
        return {**result, "status": "unavailable"}
    if len(entries) > MAX_LABEL_BUNDLE_ENTRIES:
        return {
            **result,
            "status": "scan_limit_reached",
            "directory_entries_scanned": len(entries),
            "directory_entry_limit": MAX_LABEL_BUNDLE_ENTRIES,
        }
    try:
        unsafe_entry = any(
            entry.is_symlink()
            or bool(getattr(entry.lstat(), "st_file_attributes", 0)
                    & REPARSE_POINT_ATTRIBUTE)
            for entry in entries
        )
    except OSError:
        return {**result, "status": "unavailable"}
    if unsafe_entry:
        return {
            **result,
            "status": "unsafe_entry_present",
            "directory_entries_scanned": len(entries),
        }
    bundles = [entry for entry in entries if entry.is_dir()]
    return {
        **result,
        "status": "inventory_only" if bundles else "empty",
        "bundle_count": len(bundles),
        "bundle_ids": [entry.name for entry in bundles[:12]],
        "directory_entries_scanned": len(entries),
    }


def _load_pinned_module(
    record: dict[str, Any] | None, key: str,
) -> tuple[Any | None, str | None]:
    verified, error = _verify_code_record(record, key)
    if error or verified is None:
        return None, error or f"{key}_pin_invalid"
    if verified.get("activation") not in {
        "local_diagnostic_only", "reviewed_diagnostic_only", "approved_active",
    }:
        return None, f"{key}_not_reviewed_for_execution"
    path = ROOT / str(verified["code_path"])
    module_name = f"_codex_pinned_{key}"
    try:
        expected_path = path.resolve(strict=True)
        source_bytes = expected_path.read_bytes()
        if (len(source_bytes) > MAX_VERIFIER_CODE_BYTES
                or hashlib.sha256(source_bytes).hexdigest() != verified.get("code_sha256")):
            return None, f"{key}_code_hash_mismatch_before_import"
        existing = sys.modules.get(module_name)
        if existing is not None:
            loaded_path = Path(getattr(existing, "__file__", "")).resolve(strict=True)
            loaded_hash = hashlib.sha256(loaded_path.read_bytes()).hexdigest()
            if loaded_path != expected_path or loaded_hash != verified.get("code_sha256"):
                return None, f"{key}_preloaded_module_mismatch"
            return existing, None
        module = types.ModuleType(module_name)
        module.__file__ = str(expected_path)
        module.__package__ = ""
        sys.modules[module_name] = module
        old_flag = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        try:
            code = compile(source_bytes, str(expected_path), "exec", dont_inherit=True)
            exec(code, module.__dict__)
        except Exception:
            sys.modules.pop(module_name, None)
            raise
        finally:
            sys.dont_write_bytecode = old_flag
        loaded_path = Path(getattr(module, "__file__", "")).resolve(strict=True)
        loaded_hash = hashlib.sha256(loaded_path.read_bytes()).hexdigest()
    except Exception as error:
        return None, f"{key}_pinned_import_failed:{type(error).__name__}"
    if (loaded_path != expected_path
            or loaded_hash != verified.get("code_sha256")):
        sys.modules.pop(module_name, None)
        return None, f"{key}_runtime_code_mismatch"
    return module, None


def _validate_source_verification_result(
    result: Any,
    module: Any,
    source_record: dict[str, Any] | None,
    cohort: dict[str, Any] | None,
    contract_hashes: dict[str, str],
) -> dict[str, Any]:
    errors: list[str] = []
    if not isinstance(result, dict):
        return {"status": "invalid", "valid": False,
                "blockers": ["source_verification_result_not_object"]}
    if result.get("schema_version") != 1 or result.get("verifier_id") != (
            EXPECTED_VERIFIER_IDS["source_asof_and_completeness_verifier"]):
        errors.append("source_verification_result_identity_invalid")
    module_path = getattr(module, "__file__", None)
    try:
        actual_module_path = Path(module_path).resolve(strict=True)
        actual_code_sha256 = hashlib.sha256(actual_module_path.read_bytes()).hexdigest()
    except (OSError, TypeError, ValueError):
        actual_module_path = None
        actual_code_sha256 = None
    expected_code_sha256 = (
        source_record.get("code_sha256") if isinstance(source_record, dict) else None
    )
    if (actual_code_sha256 is None
            or result.get("verifier_code_sha256") != actual_code_sha256
            or (expected_code_sha256 is not None
                and result.get("verifier_code_sha256") != expected_code_sha256)):
        errors.append("source_verification_result_code_binding_invalid")
    expected_contracts = {
        "feature": contract_hashes.get("feature"),
        "policy": contract_hashes.get("policy"),
        "cohort": contract_hashes.get("cohort"),
    }
    if result.get("contract_sha256") != expected_contracts:
        errors.append("source_verification_result_contract_binding_invalid")
    trusted = cohort.get("trusted_verifiers") if isinstance(cohort, dict) else None
    trusted = trusted if isinstance(trusted, dict) else {}
    source_pin = trusted.get("source_asof_and_completeness_verifier")
    source_pin = source_pin if isinstance(source_pin, dict) else {}
    expected_dependencies = source_pin.get("dependency_pins")
    observed_dependencies = result.get("dependency_code_sha256")
    if not isinstance(expected_dependencies, dict) or not isinstance(observed_dependencies, dict):
        errors.append("source_verification_dependency_binding_missing")
    else:
        expected_dependency_hashes = {
            name: record.get("code_sha256")
            for name, record in expected_dependencies.items()
            if isinstance(record, dict)
        }
        if observed_dependencies != expected_dependency_hashes:
            errors.append("source_verification_dependency_binding_invalid")
    status = result.get("status")
    if status not in {"blocked", "computed_unverified", "verified"}:
        errors.append("source_verification_status_invalid")
    blockers = result.get("blockers")
    if not isinstance(blockers, list) or any(not isinstance(item, str) for item in blockers):
        errors.append("source_verification_blockers_invalid")
        blockers = []
    overflow = result.get("blocker_overflow_count")
    if type(overflow) is not int or overflow < 0:
        errors.append("source_verification_blocker_overflow_invalid")
        overflow = 1
    elif overflow != 0:
        errors.append("source_verification_blocker_overflow_nonzero")
    if status == "verified":
        required_true = (
            "source_asof_verified",
            "candidate_inventory_completeness_verified",
            "fire_history_completeness_verified",
            "trusted_availability_evidence_validated",
            "issue_schedule_is_trusted",
            "dependency_modules_loaded",
        )
        if blockers or overflow != 0 or any(result.get(key) is not True for key in required_true):
            errors.append("source_verification_verified_state_inconsistent")
    execution = result.get("execution")
    if not isinstance(execution, dict):
        errors.append("source_verification_execution_boundary_missing")
    else:
        for key in (
            "network_requests_performed", "provider_requests_performed",
            "writes_performed", "training_invoked", "scoring_invoked",
        ):
            if execution.get(key) is not False:
                errors.append(f"source_verification_execution_boundary_invalid:{key}")
    authorization_fields = (
        "feature_table_authorized", "training_authorized", "scoring_authorized",
    )
    for key in authorization_fields:
        value = result.get(key)
        if type(value) is not bool:
            errors.append(f"source_verification_authorization_flag_invalid:{key}")
        elif status != "verified" and value is not False:
            errors.append(f"source_verification_unverified_state_authorized:{key}")
    if (result.get("training_authorized") is True
            and result.get("feature_table_authorized") is not True):
        errors.append("source_verification_training_authorized_without_feature_table")
    if (result.get("scoring_authorized") is True
            and result.get("feature_table_authorized") is not True):
        errors.append("source_verification_scoring_authorized_without_feature_table")
    try:
        payload = dict(result)
        claimed_result_sha256 = payload.pop("result_sha256", None)
        canonical = json.dumps(
            payload, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        actual_result_sha256 = hashlib.sha256(
            SOURCE_VERIFICATION_RESULT_DOMAIN + canonical
        ).hexdigest()
    except (TypeError, ValueError):
        claimed_result_sha256 = None
        actual_result_sha256 = None
    if (not isinstance(claimed_result_sha256, str)
            or not SHA256_RE.fullmatch(claimed_result_sha256)
            or claimed_result_sha256 != actual_result_sha256):
        errors.append("source_verification_result_hash_invalid")
    errors = list(dict.fromkeys(errors))
    return {
        "status": "valid" if not errors else "invalid",
        "valid": not errors,
        "result_status": status,
        "result_sha256": result.get("result_sha256"),
        "blocker_count": len(blockers),
        "blocker_overflow_count": overflow,
        "blockers": errors,
        "hash_is_integrity_only_not_authenticity": True,
    }


def _validate_settled_label_verification_result(
    result: Any,
    module: Any,
    verifier_record: dict[str, Any] | None,
    contract_hashes: dict[str, str],
) -> dict[str, Any]:
    errors: list[str] = []
    if not isinstance(result, dict):
        return {"status": "invalid", "valid": False,
                "blockers": ["settled_label_verification_result_not_object"]}
    if result.get("schema_version") != 1 or result.get("verifier_id") != (
            EXPECTED_VERIFIER_IDS["settled_label_verifier"]):
        errors.append("settled_label_verification_identity_invalid")
    expected_code_sha256 = (
        verifier_record.get("code_sha256")
        if isinstance(verifier_record, dict) else None
    )
    if (not isinstance(expected_code_sha256, str)
            or result.get("verifier_code_sha256") != expected_code_sha256):
        errors.append("settled_label_verification_code_binding_invalid")
    expected_contracts = {
        name: contract_hashes.get(name)
        for name in ("feature", "label", "policy", "cohort")
    }
    if result.get("contract_hashes") != expected_contracts:
        errors.append("settled_label_verification_contract_binding_invalid")
    status = result.get("status")
    if status not in {"blocked", "computed_unverified"}:
        errors.append("settled_label_verification_status_invalid")
    blockers = result.get("blockers")
    if not isinstance(blockers, list) or any(not isinstance(item, str) for item in blockers):
        errors.append("settled_label_verification_blockers_invalid")
        blockers = []
    execution = result.get("execution")
    if not isinstance(execution, dict):
        errors.append("settled_label_verification_execution_missing")
    else:
        for key in (
            "label_rows_read", "proof_rows_read", "provider_requests_performed",
            "network_requests_performed", "writes_performed", "training_invoked",
            "scoring_invoked",
        ):
            if execution.get(key) is not False:
                errors.append(f"settled_label_verification_boundary_invalid:{key}")
        for key in (
            "bundle_manifests_read", "label_artifact_bytes_read",
            "candidate_label_crosswalk_invoked",
        ):
            if type(execution.get(key)) is not bool:
                errors.append(f"settled_label_verification_execution_flag_invalid:{key}")
        scanned_bytes = execution.get("bundle_related_bytes_read")
        if (type(scanned_bytes) is not int or scanned_bytes < 0
                or scanned_bytes > module.MAX_LABEL_SCAN_BYTES):
            errors.append("settled_label_verification_scan_byte_budget_invalid")
    for key in (
        "labels_verified", "maturity_verified", "opportunity_verified",
        "candidate_label_coverage_verified", "feature_table_authorized",
        "training_authorized", "scoring_authorized",
    ):
        if result.get(key) is not False:
            errors.append(f"settled_label_verification_claim_must_remain_false:{key}")
    if result.get("integrity_only") is not True:
        errors.append("settled_label_verification_integrity_scope_invalid")
    if status == "computed_unverified":
        bundles = result.get("bundles")
        if (not isinstance(bundles, list) or not bundles
                or any(not isinstance(item, dict)
                       or item.get("status") != "computed_unverified"
                       for item in bundles)):
            errors.append("settled_label_computed_state_inconsistent")
    try:
        payload = dict(result)
        claimed_result_sha256 = payload.pop("result_sha256", None)
        canonical = json.dumps(
            payload, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        actual_result_sha256 = hashlib.sha256(
            module.RESULT_DOMAIN + canonical
        ).hexdigest()
    except (AttributeError, TypeError, ValueError):
        claimed_result_sha256 = None
        actual_result_sha256 = None
    if (not isinstance(claimed_result_sha256, str)
            or not SHA256_RE.fullmatch(claimed_result_sha256)
            or claimed_result_sha256 != actual_result_sha256):
        errors.append("settled_label_verification_result_hash_invalid")
    errors = list(dict.fromkeys(errors))
    return {
        "status": "valid" if not errors else "invalid",
        "valid": not errors,
        "result_status": status,
        "result_sha256": result.get("result_sha256"),
        "blocker_count": len(blockers),
        "blockers": errors,
        "hash_is_integrity_only_not_authenticity": True,
    }


def create_plan() -> dict[str, Any]:
    """Return current local readiness without opening a training/scoring path."""
    blockers: list[str] = []
    feature, policy, cohort, contract_hashes, contract_blockers = _contract_result()
    blockers.extend(contract_blockers)
    source_verifier = None
    settled_label_verifier = None
    settled_label_verifier_record = None
    crosswalk_validator = None
    split_purge = None
    trainer_gate_module = None
    local_inventory: dict[str, Any] | None = None
    split_result: dict[str, Any] | None = None
    verifier_pins: dict[str, Any] = {}
    candidate_count: int | None = None
    source_verification: dict[str, Any] | None = None
    source_verification_audit: dict[str, Any] | None = None
    source_verifier_invocation_attempted = False
    source_verifier_record: dict[str, Any] | None = None
    settled_label_verifier_invocation_attempted = False
    settled_label_verification: dict[str, Any] | None = None
    settled_label_verification_audit: dict[str, Any] | None = None

    if cohort is not None:
        pins = cohort.get("trusted_verifiers")
        for key in (
            "source_asof_and_completeness_verifier",
            "settled_label_verifier",
            "candidate_issue_inventory_verifier",
            "chronological_split_and_target_purge_verifier",
        ):
            raw_record = pins.get(key) if isinstance(pins, dict) else None
            record, error = _verify_code_record(raw_record, key)
            activation_approved = bool(
                record and record.get("activation") == "approved_active"
            )
            verifier_pins[key] = {
                "verifier_id": record.get("verifier_id") if record else None,
                "code_path": record.get("code_path") if record else None,
                "code_sha256": record.get("code_sha256") if record else None,
                "activation": record.get("activation") if record else None,
                "source_file_hash_matches": error is None and record is not None,
                "activation_approved": activation_approved,
                "activation_local_diagnostic_only": bool(
                    record and record.get("activation") == "local_diagnostic_only"
                    and error is None
                ),
            }
            if error:
                blockers.append(error)
            elif not activation_approved:
                blockers.append(f"{key}_not_approved_active")
            if key in {
                "source_asof_and_completeness_verifier",
                "settled_label_verifier",
                "chronological_split_and_target_purge_verifier",
            }:
                module, module_error = _load_pinned_module(record, key)
                if module_error:
                    blockers.append(module_error)
                elif key == "source_asof_and_completeness_verifier":
                    source_verifier = module
                    source_verifier_record = record
                elif key == "settled_label_verifier":
                    settled_label_verifier = module
                    settled_label_verifier_record = record
                else:
                    split_purge = module
        adapter = cohort.get("candidate_label_crosswalk_adapter")
        adapter_record = None
        if isinstance(adapter, dict):
            adapter_record = {
                "verifier_id": adapter.get("verifier_id"),
                "code_path": adapter.get("code_path"),
                "code_sha256": adapter.get("code_sha256"),
                "activation": adapter.get("activation"),
            }
        adapter_record, adapter_error = _verify_code_record(
            adapter_record, "candidate_label_crosswalk_adapter",
        )
        adapter_activation_approved = bool(
            adapter_record
            and adapter_record.get("activation") == "approved_active"
        )
        verifier_pins["candidate_label_crosswalk_adapter"] = {
            "verifier_id": (
                adapter_record.get("verifier_id") if adapter_record else None
            ),
            "code_path": adapter_record.get("code_path") if adapter_record else None,
            "code_sha256": adapter_record.get("code_sha256") if adapter_record else None,
            "activation": adapter_record.get("activation") if adapter_record else None,
            "source_file_hash_matches": (
                adapter_error is None and adapter_record is not None
            ),
            "activation_approved": adapter_activation_approved,
        }
        if adapter_error:
            blockers.append(adapter_error)
        elif not adapter_activation_approved:
            blockers.append("candidate_label_crosswalk_adapter_not_approved_active")
        if adapter_record is not None and adapter_error is None:
            adapter_module, adapter_module_error = _load_pinned_module(
                adapter_record, "candidate_label_crosswalk_adapter",
            )
            if adapter_module_error:
                blockers.append(adapter_module_error)
            elif callable(getattr(adapter_module, "validate_candidate_label_crosswalk", None)):
                crosswalk_validator = adapter_module.validate_candidate_label_crosswalk
            else:
                blockers.append("candidate_label_crosswalk_validator_entrypoint_missing")

        training_gate_contract = cohort.get("training_gate")
        raw_preflight_gate = (
            training_gate_contract.get("preflight_gate")
            if isinstance(training_gate_contract, dict) else None
        )
        preflight_gate_record = None
        if isinstance(raw_preflight_gate, dict):
            preflight_gate_record = {
                "verifier_id": raw_preflight_gate.get("gate_id"),
                "code_path": raw_preflight_gate.get("code_path"),
                "code_sha256": raw_preflight_gate.get("code_sha256"),
                "activation": raw_preflight_gate.get("activation"),
            }
        preflight_gate_record, preflight_gate_error = _verify_code_record(
            preflight_gate_record, "trainer_preflight_gate",
        )
        verifier_pins["trainer_preflight_gate"] = {
            "verifier_id": (
                preflight_gate_record.get("verifier_id")
                if preflight_gate_record else None
            ),
            "code_path": (
                preflight_gate_record.get("code_path")
                if preflight_gate_record else None
            ),
            "code_sha256": (
                preflight_gate_record.get("code_sha256")
                if preflight_gate_record else None
            ),
            "activation": (
                preflight_gate_record.get("activation")
                if preflight_gate_record else None
            ),
            "source_file_hash_matches": (
                preflight_gate_error is None and preflight_gate_record is not None
            ),
            "activation_approved": False,
            "authorization_capability": False,
        }
        if preflight_gate_error:
            blockers.append(preflight_gate_error)
        elif preflight_gate_record is not None:
            trainer_gate_module, gate_module_error = _load_pinned_module(
                preflight_gate_record, "trainer_preflight_gate",
            )
            if gate_module_error:
                blockers.append(gate_module_error)
            elif not callable(getattr(
                trainer_gate_module, "evaluate_training_readiness", None
            )):
                trainer_gate_module = None
                blockers.append("trainer_preflight_gate_entrypoint_missing")

    try:
        if source_verifier is None:
            blockers.append("v3_source_verifier_not_pinned_for_diagnostics")
        else:
            source_verifier_invocation_attempted = True
            source_verification = source_verifier.verify_local_candidate_sources()
            source_verification_audit = _validate_source_verification_result(
                source_verification,
                source_verifier,
                source_verifier_record,
                cohort,
                contract_hashes,
            )
            if source_verification_audit.get("valid") is not True:
                blockers.append("v3_source_verification_receipt_invalid")
                audit_blockers = source_verification_audit.get("blockers")
                if isinstance(audit_blockers, list):
                    blockers.extend(
                        f"source_receipt:{item}" for item in audit_blockers
                        if isinstance(item, str)
                    )
            if source_verification_audit.get("result_status") != "verified":
                blockers.append("v3_source_verification_not_verified")
        if isinstance(source_verification, dict):
            local_inventory = source_verification.get("candidate_inventory")
            if not isinstance(local_inventory, dict):
                local_inventory = None
            source_blockers = source_verification.get("blockers")
            if isinstance(source_blockers, list):
                blockers.extend(item for item in source_blockers if isinstance(item, str))
            if source_verification.get("source_asof_verified") is not True:
                blockers.append("v3_source_asof_completeness_not_verified")
            if source_verification.get("candidate_inventory_completeness_verified") is not True:
                blockers.append("v3_candidate_issue_inventory_completeness_not_verified")
            if source_verification.get("fire_history_completeness_verified") is not True:
                blockers.append("v3_fire_history_region_completeness_not_verified")
            if source_verification.get("feature_table_authorized") is not True:
                blockers.append("v3_feature_table_not_authorized_by_source_verifier")
            if source_verification.get("training_authorized") is not True:
                blockers.append("v3_training_not_authorized_by_source_verifier")
        if source_verification is not None and not isinstance(source_verification, dict):
            raise RuntimeError("v3_source_verification_result_invalid")
        if local_inventory is None:
            blockers.append("v3_candidate_inventory_not_available_from_source_verifier")
        elif local_inventory.get("status") != "computed":
            inventory_blockers = local_inventory.get("blockers", [])
            blockers.extend(
                item for item in inventory_blockers if isinstance(item, str)
            )
            if not inventory_blockers:
                blockers.append("v3_candidate_inventory_not_computed")
        else:
            candidate_count = local_inventory.get("candidate_bundle_count")
            if local_inventory.get("source_evidence_reverified") is not False:
                blockers.append("v3_inventory_source_evidence_claim_invalid")
            else:
                blockers.append("v3_candidate_source_receipts_not_verified")
            if local_inventory.get("complete_local_root_scan") is not True:
                blockers.append("v3_candidate_inventory_root_scan_incomplete")

        if cohort is not None and policy is not None and local_inventory is not None:
            policy_split = policy.get("split")
            cutoffs = policy_split.get("cutoffs_utc") if isinstance(policy_split, dict) else None
            groups = local_inventory.get("candidate_issue_groups")
            if (local_inventory.get("status") == "computed"
                    and isinstance(groups, list) and groups
                    and isinstance(cutoffs, dict)
                    and all(isinstance(cutoffs.get(name), str) for name in (
                        "train_start_utc", "train_end_exclusive_utc",
                        "calibration_start_utc", "validation_start_utc",
                        "test_start_utc", "test_end_exclusive_utc",
                    ))):
                if split_purge is None:
                    blockers.append("v3_split_purge_not_pinned_for_execution")
                else:
                    try:
                        split_result = split_purge.verify_issue_time_split(
                            groups,
                            cutoffs,
                            minimum_issue_groups_per_partition=(
                                policy_split.get("minimum_issue_groups_per_partition", 3)
                            ),
                            evaluation_policy_sha256=contract_hashes["policy"],
                            cohort_binding_contract_sha256=contract_hashes["cohort"],
                        )
                    except (TypeError, ValueError) as error:
                        blockers.append(
                            f"v3_split_purge_failed:{getattr(error, 'code', type(error).__name__)}"
                        )
                    if split_result is None:
                        pass
                    elif split_result.get("status") != "computed":
                        blockers.append("v3_split_purge_not_computed")
                    else:
                        blockers.append("v3_split_purge_computed_not_trusted")
            else:
                blockers.append("v3_split_purge_not_computable_from_local_inventory")
    except Exception as error:
        blockers.append(f"v3_preflight_component_unavailable:{type(error).__name__}")

    labels = _label_bundle_inventory()
    if labels.get("status") != "inventory_only" or labels.get("bundle_count", 0) == 0:
        blockers.append("v3_settled_label_bundle_missing")
    else:
        blockers.append("v3_settled_label_bundle_not_verified")
    if settled_label_verifier is None:
        blockers.append("v3_settled_label_verifier_unavailable")
    else:
        settled_label_verifier_invocation_attempted = True
        settled_label_verification = settled_label_verifier.verify_local_settled_label_bundles(
            expected_verifier_code_sha256=(
                settled_label_verifier_record.get("code_sha256")
                if isinstance(settled_label_verifier_record, dict) else ""
            ),
            expected_contract_hashes={
                name: contract_hashes.get(name)
                for name in ("feature", "label", "policy", "cohort")
            },
            crosswalk_validator=crosswalk_validator,
        )
        settled_label_verification_audit = _validate_settled_label_verification_result(
            settled_label_verification,
            settled_label_verifier,
            settled_label_verifier_record,
            contract_hashes,
        )
        if settled_label_verification_audit.get("valid") is not True:
            blockers.append("v3_settled_label_verification_receipt_invalid")
        if settled_label_verification_audit.get("result_status") != "computed_unverified":
            blockers.append("v3_settled_label_bundle_verification_not_computed")
        result_blockers = settled_label_verification.get("blockers")
        if isinstance(result_blockers, list):
            blockers.extend(
                item for item in result_blockers if isinstance(item, str)
            )
    blockers.extend([
        "v3_settled_label_maturity_and_opportunity_proofs_not_verified",
        "v3_candidate_label_adapter_not_integrated_with_trainer",
        "v3_training_and_scoring_remain_disabled",
    ])
    blockers = list(dict.fromkeys(blockers))

    feature_id = (
        feature.get("contract_id") if isinstance(feature, dict) else None
    )
    result = {
        "schema_version": 1,
        "command": "combined-v3-training-plan",
        "planner_id": PLANNER_ID,
        "status": "blocked" if blockers else "readiness_computed_execution_disabled",
        "feature_contract": {
            "contract_id": feature_id,
            "sha256": contract_hashes.get("feature"),
            "predictor_count": feature.get("predictor_count") if feature else None,
            "status": feature.get("status") if feature else None,
        },
        "evaluation_policy": {
            "policy_id": policy.get("policy_id") if policy else None,
            "policy_status": policy.get("policy_status") if policy else None,
            "sha256": contract_hashes.get("policy"),
            "validation_start_utc": (
                policy.get("split", {}).get("cutoffs_utc", {}).get("validation_start_utc")
                if policy and isinstance(policy.get("split"), dict)
                and isinstance(policy.get("split", {}).get("cutoffs_utc"), dict)
                else None
            ),
        },
        "cohort_binding": {
            "contract_id": cohort.get("contract_id") if cohort else None,
            "status": cohort.get("status") if cohort else None,
            "sha256": contract_hashes.get("cohort"),
            "trainer_integration_status": (
                cohort.get("training_gate", {}).get("trainer_integration_status")
                if cohort and isinstance(cohort.get("training_gate"), dict) else None
            ),
        },
        "verifier_pin_audit": verifier_pins,
        "source_verification": source_verification,
        "source_verification_receipt_audit": source_verification_audit,
        "candidate_inventory": local_inventory,
        "candidate_issue_group_count": candidate_count,
        "split_purge_result": split_result,
        "settled_label_bundle_inventory": labels,
        "settled_label_verification": settled_label_verification,
        "settled_label_verification_receipt_audit": settled_label_verification_audit,
        "acceptance": {
            "source_asof_verified": False,
            "candidate_inventory_completeness_verified": False,
            "settled_labels_verified": False,
            "maturity_and_opportunity_proofs_verified": False,
            "class_support_verified": False,
            "model_matrix_preparation_ready": False,
            "training_ready": False,
            "scoring_ready": False,
        },
        "matrix_preparation_ready": False,
        "matrix_preparation_blocker": (
            "requires reviewed adapter plus approved source/label/split evidence"
        ),
        "blockers": blockers,
        "execution": {
            "label_rows_read": False,
            "proof_rows_read": False,
            "row_read_provenance": {
                "label_rows": None,
                "proof_rows": None,
            },
            "row_read_receipt_audits": {},
            "source_verifier_invocation_attempted": source_verifier_invocation_attempted,
            "source_verifier_invoked": source_verification is not None,
            "source_rows_scanned": bool(
                isinstance(source_verification, dict)
                and isinstance(source_verification.get("execution"), dict)
                and source_verification["execution"].get("source_rows_scanned") is True
            ),
            "settled_label_verifier_invocation_attempted": (
                settled_label_verifier_invocation_attempted
            ),
            "settled_label_verifier_invoked": settled_label_verification is not None,
            "label_bundle_manifests_read": bool(
                isinstance(settled_label_verification, dict)
                and isinstance(settled_label_verification.get("execution"), dict)
                and settled_label_verification["execution"].get(
                    "bundle_manifests_read"
                ) is True
            ),
            "label_artifact_bytes_read": bool(
                isinstance(settled_label_verification, dict)
                and isinstance(settled_label_verification.get("execution"), dict)
                and settled_label_verification["execution"].get(
                    "label_artifact_bytes_read"
                ) is True
            ),
            "candidate_label_crosswalk_invoked": bool(
                isinstance(settled_label_verification, dict)
                and isinstance(settled_label_verification.get("execution"), dict)
                and settled_label_verification["execution"].get(
                    "candidate_label_crosswalk_invoked"
                ) is True
            ),
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
    }
    if trainer_gate_module is None:
        result["trainer_gate"] = {
            "schema_version": 1,
            "gate_id": EXPECTED_VERIFIER_IDS["trainer_preflight_gate"],
            "status": "blocked",
            "blockers": ["trainer_preflight_gate_not_loaded_from_pinned_code"],
            "training_authorized": False,
            "trainer_invocation_allowed": False,
            "scoring_authorized": False,
            "execution_disabled": True,
        }
    else:
        try:
            result["trainer_gate"] = (
                trainer_gate_module.evaluate_training_readiness(
                    result, policy, cohort,
                )
            )
        except Exception as error:
            result["trainer_gate"] = {
                "schema_version": 1,
                "gate_id": EXPECTED_VERIFIER_IDS["trainer_preflight_gate"],
                "status": "blocked_diagnostic_only",
                "blockers": [
                    f"trainer_preflight_gate_evaluation_failed:{type(error).__name__}"
                ],
                "training_authorized": False,
                "trainer_invocation_allowed": False,
                "scoring_authorized": False,
                "execution_disabled": True,
            }
    gate_report = result.get("trainer_gate")
    gate_blockers = gate_report.get("blockers") if isinstance(gate_report, dict) else None
    if not isinstance(gate_blockers, list):
        gate_blockers = ["trainer_preflight_gate_result_invalid"]
        result["trainer_gate"] = {
            "schema_version": 1,
            "gate_id": EXPECTED_VERIFIER_IDS["trainer_preflight_gate"],
            "status": "blocked",
            "blockers": gate_blockers,
            "training_authorized": False,
            "trainer_invocation_allowed": False,
            "scoring_authorized": False,
            "execution_disabled": True,
        }
    result["trainer_gate"]["blocker_count"] = len(gate_blockers)
    merged_blockers = list(blockers)
    if gate_blockers:
        merged_blockers.append("trainer_preflight_gate_blocked")
    result["blockers"] = list(dict.fromkeys(merged_blockers))
    result["status"] = (
        "blocked" if result["blockers"] else "readiness_computed_execution_disabled"
    )
    return result


def main() -> int:
    result = create_plan()
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
    return 0 if result.get("status") == "readiness_computed_execution_disabled" else 1


if __name__ == "__main__":
    raise SystemExit(main())
