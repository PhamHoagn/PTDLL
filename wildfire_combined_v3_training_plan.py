"""Read-only readiness plan for the combined-v3 wildfire training cohort.

This command connects the existing local inventory, split/purge and contract
checks into one diagnostic. It never reads label Parquet, invokes a trainer,
scores a model, writes project artifacts, or promotes a caller claim into
trusted evidence. Interpreter bytecode generation is disabled by the CLI.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
CONTRACT_ROOT = ROOT / "contracts"
FEATURE_CONTRACT_PATH = CONTRACT_ROOT / "wildfire_operational_forecast_24h_v3_combined.json"
POLICY_PATH = CONTRACT_ROOT / "operational_wildfire_evaluation_policy_v3.json"
COHORT_PATH = CONTRACT_ROOT / "wildfire_combined_v3_cohort_binding_v1.json"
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
}
MAX_CONTRACT_BYTES = 2 * 1024 * 1024
MAX_LABEL_BUNDLE_ENTRIES = 512
MAX_VERIFIER_CODE_BYTES = 16 * 1024 * 1024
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
    with path.open("rb") as stream:
        raw = stream.read(MAX_CONTRACT_BYTES + 1)
    if len(raw) > MAX_CONTRACT_BYTES:
        raise ValueError("contract_too_large")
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
    previous_flag = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        import wildfire_prospective_contracts as runtime_contracts
    except Exception:
        runtime_contracts = None
    finally:
        sys.dont_write_bytecode = previous_flag
    if feature is not None and (
        feature.get("contract_id") != "wildfire_operational_forecast_24h_v3_combined"
        or feature.get("predictor_count") != 26
        or feature.get("status") not in {"design_only", "approved"}
    ):
        blockers.append("feature_contract_identity_or_shape_invalid")
    if runtime_contracts is None:
        blockers.append("runtime_feature_contract_pins_unavailable")
    elif (runtime_contracts.COMBINED_FEATURE_CONTRACT_ID
          != "wildfire_operational_forecast_24h_v3_combined"
          or hashes.get("feature")
          != runtime_contracts.COMBINED_FEATURE_CONTRACT_SHA256
          or feature is None
          or feature.get("contract_id")
          != runtime_contracts.COMBINED_FEATURE_CONTRACT_ID):
        blockers.append("feature_contract_runtime_pin_mismatch")
    if cohort is not None:
        cohort_contracts = cohort.get("contracts")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("label_semantics_contract_id")
                != "firms_matured_cell_window_event_24h_v1"
                or runtime_contracts is None
                or cohort_contracts.get("label_semantics_contract_sha256")
                != runtime_contracts.LABEL_CONTRACT_SHA256):
            blockers.append("cohort_label_contract_pin_mismatch")
    if cohort is not None:
        cohort_contracts = cohort.get("contracts")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("feature_contract_id")
                != "wildfire_operational_forecast_24h_v3_combined"
                or cohort_contracts.get("feature_contract_sha256")
                != hashes.get("feature")):
            blockers.append("cohort_feature_contract_pin_mismatch")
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


def _load_local_modules() -> tuple[Any, Any, Any]:
    old_flag = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        import wildfire_combined_v3_candidate_inventory as candidate_inventory
        import wildfire_combined_v3_split_purge as split_purge
        import wildfire_prospective_contracts as contracts
    finally:
        sys.dont_write_bytecode = old_flag
    return candidate_inventory, split_purge, contracts


def create_plan() -> dict[str, Any]:
    """Return current local readiness without opening a training/scoring path."""
    blockers: list[str] = []
    try:
        candidate_inventory, split_purge, contracts = _load_local_modules()
    except Exception as error:
        candidate_inventory = split_purge = contracts = None
        blockers.append(f"v3_preflight_component_import_failed:{type(error).__name__}")
    feature, policy, cohort, contract_hashes, contract_blockers = _contract_result()
    blockers.extend(contract_blockers)
    local_inventory: dict[str, Any] | None = None
    split_result: dict[str, Any] | None = None
    verifier_pins: dict[str, Any] = {}
    candidate_count: int | None = None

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
            }
            if error:
                blockers.append(error)
            elif not activation_approved:
                blockers.append(f"{key}_not_approved_active")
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

    try:
        if candidate_inventory is None or split_purge is None or contracts is None:
            raise RuntimeError("v3_preflight_component_unavailable")
        local_inventory = candidate_inventory.scan_local_candidate_inventory()
        if local_inventory.get("status") != "computed":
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
    blockers.extend([
        "v3_source_asof_completeness_not_verified",
        "v3_settled_label_maturity_and_opportunity_proofs_not_verified",
        "v3_candidate_label_adapter_not_integrated_with_trainer",
        "v3_training_and_scoring_remain_disabled",
    ])
    blockers = list(dict.fromkeys(blockers))

    feature_id = (
        feature.get("contract_id") if isinstance(feature, dict) else None
    )
    return {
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
        "candidate_inventory": local_inventory,
        "candidate_issue_group_count": candidate_count,
        "split_purge_result": split_result,
        "settled_label_bundle_inventory": labels,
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
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
    }


def main() -> int:
    result = create_plan()
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
    return 0 if result.get("status") == "readiness_computed_execution_disabled" else 1


if __name__ == "__main__":
    raise SystemExit(main())
