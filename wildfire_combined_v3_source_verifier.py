"""Offline source-binding diagnostics for the combined-v3 wildfire cohort.

This module re-reads local candidate and source bundles through the existing
bounded readers. Local hash/schema consistency is reported separately from
source authenticity, as-of proof, and cohort completeness. It never promotes
manifest booleans or hash-shaped values into trusted evidence.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
FEATURE_CONTRACT_PATH = ROOT / "contracts" / "wildfire_operational_forecast_24h_v3_combined.json"
POLICY_PATH = ROOT / "contracts" / "operational_wildfire_evaluation_policy_v3.json"
COHORT_PATH = ROOT / "contracts" / "wildfire_combined_v3_cohort_binding_v1.json"
FEATURE_CONTRACT_ID = "wildfire_operational_forecast_24h_v3_combined"
POLICY_ID = "operational_wildfire_evaluation_policy_v3"
COHORT_ID = "wildfire_combined_v3_candidate_label_cohort_binding_v1"
VERIFIER_ID = "wildfire_combined_v3_source_asof_completeness_verifier"
RESULT_DOMAIN = b"wildfire-combined-v3-source-verification-v1\n"
MAX_CONTRACT_BYTES = 2 * 1024 * 1024
MAX_VERIFIER_CODE_BYTES = 16 * 1024 * 1024
MAX_CANDIDATE_ISSUES = 2048
MAX_EXPECTED_ISSUES = 10000
MAX_DIAGNOSTIC_BLOCKERS = 256
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
SOURCE_DEPENDENCY_PATHS = {
    "wildfire_prospective_contracts": "wildfire_prospective_contracts.py",
    "wildfire_combined_v2_sources": "wildfire_combined_v2_sources.py",
    "wildfire_combined_v2_features": "wildfire_combined_v2_features.py",
    "wildfire_combined_v2_assembler": "wildfire_combined_v2_assembler.py",
    "wildfire_combined_v2_candidates": "wildfire_combined_v2_candidates.py",
    "wildfire_combined_v3_candidate_inventory": (
        "wildfire_combined_v3_candidate_inventory.py"
    ),
}
SOURCE_DEPENDENCY_IMPORT_ORDER = tuple(SOURCE_DEPENDENCY_PATHS)


class SourceVerifierError(ValueError):
    """Stable, non-sensitive diagnostic from the offline source verifier."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _is_reparse(info: os.stat_result) -> bool:
    return (
        stat.S_ISLNK(info.st_mode)
        or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
    )


def _signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        int(info.st_dev), int(info.st_ino), int(info.st_mode), int(info.st_size),
        int(info.st_mtime_ns),
    )


def _confined_file(path: Path, *, maximum_bytes: int) -> tuple[Path, bytes]:
    try:
        root = ROOT.resolve(strict=True)
        absolute = Path(os.path.abspath(path))
        relative = absolute.relative_to(root)
        current = root
        for part in relative.parts:
            current = current / part
            info = current.lstat()
            if _is_reparse(info):
                raise SourceVerifierError("source_verifier_reparse_point_forbidden")
        resolved = current.resolve(strict=True)
        if (not resolved.is_relative_to(root) or not resolved.is_file()
                or resolved.stat().st_size > maximum_bytes):
            raise SourceVerifierError("source_verifier_local_file_invalid")
        with resolved.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if _is_reparse(before) or not stat.S_ISREG(before.st_mode):
                raise SourceVerifierError("source_verifier_local_file_invalid")
            if before.st_size > maximum_bytes:
                raise SourceVerifierError("source_verifier_local_file_too_large")
            raw = stream.read(maximum_bytes + 1)
            after = os.fstat(stream.fileno())
        current_info = resolved.lstat()
    except SourceVerifierError:
        raise
    except (OSError, ValueError) as error:
        raise SourceVerifierError("source_verifier_local_file_unavailable") from error
    if (len(raw) > maximum_bytes or len(raw) != before.st_size
            or _signature(before) != _signature(after)
            or _signature(after) != _signature(current_info)):
        raise SourceVerifierError("source_verifier_local_file_changed_or_too_large")
    return resolved, raw


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SourceVerifierError("source_verifier_duplicate_json_key")
        result[key] = value
    return result


def _read_contract(path: Path, expected_id: str) -> tuple[dict[str, Any], str]:
    _, raw = _confined_file(path, maximum_bytes=MAX_CONTRACT_BYTES)
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    except SourceVerifierError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise SourceVerifierError("source_verifier_contract_invalid") from error
    if (not isinstance(value, dict)
            or type(value.get("schema_version")) is not int
            or value.get("schema_version") != 1
            or value.get("contract_id", value.get("policy_id")) != expected_id):
        raise SourceVerifierError("source_verifier_contract_identity_invalid")
    return value, hashlib.sha256(raw).hexdigest()


def _verify_dependency_pins(
    cohort: dict[str, Any],
) -> tuple[dict[str, str], list[str]]:
    blockers: list[str] = []
    trusted = cohort.get("trusted_verifiers")
    trusted = trusted if isinstance(trusted, dict) else {}
    verifier = trusted.get("source_asof_and_completeness_verifier")
    verifier = verifier if isinstance(verifier, dict) else {}
    pins = verifier.get("dependency_pins")
    if not isinstance(pins, dict) or set(pins) != set(SOURCE_DEPENDENCY_PATHS):
        return {}, ["source_verifier_dependency_pins_missing_or_invalid"]
    verified: dict[str, str] = {}
    for module_name, expected_path in SOURCE_DEPENDENCY_PATHS.items():
        record = pins.get(module_name)
        if not isinstance(record, dict):
            blockers.append(f"source_verifier_dependency_pin_missing:{module_name}")
            continue
        if record.get("code_path") != expected_path:
            blockers.append(f"source_verifier_dependency_path_invalid:{module_name}")
            continue
        expected_sha = record.get("code_sha256")
        if not isinstance(expected_sha, str) or SHA256_RE.fullmatch(expected_sha) is None:
            blockers.append(f"source_verifier_dependency_hash_invalid:{module_name}")
            continue
        try:
            path, raw = _confined_file(
                ROOT / expected_path, maximum_bytes=MAX_VERIFIER_CODE_BYTES,
            )
        except SourceVerifierError as error:
            blockers.append(f"source_verifier_dependency_unavailable:{module_name}:{error.code}")
            continue
        actual_sha = hashlib.sha256(raw).hexdigest()
        if actual_sha != expected_sha:
            blockers.append(f"source_verifier_dependency_hash_mismatch:{module_name}")
            continue
        verified[module_name] = actual_sha
    inventory_pin = trusted.get("candidate_issue_inventory_verifier")
    inventory_pin = inventory_pin if isinstance(inventory_pin, dict) else {}
    inventory_dependency = pins.get("wildfire_combined_v3_candidate_inventory")
    inventory_dependency = (
        inventory_dependency if isinstance(inventory_dependency, dict) else {}
    )
    if (inventory_pin.get("code_path")
            != inventory_dependency.get("code_path")
            or inventory_pin.get("code_sha256")
            != inventory_dependency.get("code_sha256")):
        blockers.append("source_verifier_candidate_inventory_pin_disagreement")
    if inventory_pin.get("activation") not in {
        "local_diagnostic_only", "reviewed_diagnostic_only", "approved_active",
    }:
        blockers.append("source_verifier_candidate_inventory_not_reviewed_for_execution")
    return verified, list(dict.fromkeys(blockers))


def _load_dependency_modules(
    verified_hashes: dict[str, str],
) -> tuple[dict[str, Any], list[str]]:
    modules: dict[str, Any] = {}
    blockers: list[str] = []
    for module_name in SOURCE_DEPENDENCY_IMPORT_ORDER:
        expected_hash = verified_hashes.get(module_name)
        expected_path = SOURCE_DEPENDENCY_PATHS[module_name]
        if expected_hash is None:
            blockers.append(f"source_verifier_dependency_not_pinned:{module_name}")
            continue
        try:
            target_path, source_bytes = _confined_file(
                ROOT / expected_path, maximum_bytes=MAX_VERIFIER_CODE_BYTES,
            )
        except Exception as error:
            blockers.append(
                f"source_verifier_dependency_unavailable:{module_name}:{type(error).__name__}"
            )
            continue
        if hashlib.sha256(source_bytes).hexdigest() != expected_hash:
            blockers.append(f"source_verifier_dependency_runtime_mismatch:{module_name}")
            continue

        existing = sys.modules.get(module_name)
        if existing is not None:
            try:
                loaded_path = Path(getattr(existing, "__file__", "")).resolve(strict=True)
                loaded_hash = hashlib.sha256(loaded_path.read_bytes()).hexdigest()
            except (OSError, TypeError, ValueError):
                loaded_path = None
                loaded_hash = None
            if loaded_path != target_path or loaded_hash != expected_hash:
                blockers.append(
                    f"source_verifier_dependency_preloaded_module_mismatch:{module_name}"
                )
                continue
            modules[module_name] = existing
            continue

        module = types.ModuleType(module_name)
        module.__file__ = str(target_path)
        module.__package__ = ""
        prior_entry = sys.modules.get(module_name)
        sys.modules[module_name] = module
        try:
            code = compile(source_bytes, str(target_path), "exec", dont_inherit=True)
            exec(code, module.__dict__)
            loaded_path = Path(getattr(module, "__file__", "")).resolve(strict=True)
            current_hash = hashlib.sha256(loaded_path.read_bytes()).hexdigest()
        except Exception as error:
            if prior_entry is None:
                sys.modules.pop(module_name, None)
            else:
                sys.modules[module_name] = prior_entry
            blockers.append(
                f"source_verifier_dependency_import_failed:{module_name}:{type(error).__name__}"
            )
            continue
        if loaded_path != target_path or current_hash != expected_hash:
            if prior_entry is None:
                sys.modules.pop(module_name, None)
            else:
                sys.modules[module_name] = prior_entry
            blockers.append(f"source_verifier_dependency_runtime_mismatch:{module_name}")
            continue
        modules[module_name] = module
    return modules, list(dict.fromkeys(blockers))


def _canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise SourceVerifierError("source_verifier_result_not_canonical") from error


def _result_hash(value: dict[str, Any]) -> str:
    payload = dict(value)
    payload.pop("result_sha256", None)
    return hashlib.sha256(RESULT_DOMAIN + _canonical_json(payload)).hexdigest()


def _parse_utc(value: Any) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise SourceVerifierError("source_verifier_timestamp_not_utc_z")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as error:
        raise SourceVerifierError("source_verifier_timestamp_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise SourceVerifierError("source_verifier_timestamp_not_utc")
    canonical = parsed.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z",
    )
    if canonical != value:
        raise SourceVerifierError("source_verifier_timestamp_not_canonical")
    return parsed.astimezone(timezone.utc)


def _expected_issue_schedule(
    feature: dict[str, Any], policy: dict[str, Any],
) -> tuple[list[str], list[str]]:
    blockers: list[str] = []
    schedule = feature.get("issue_schedule")
    if (not isinstance(schedule, dict)
            or schedule.get("frequency") != "once_daily"
            or schedule.get("scheduled_time_utc") != "00:00:00"
            or schedule.get("timezone") != "UTC"
            or schedule.get("precision") != "whole_seconds"):
        return [], ["source_verifier_issue_schedule_contract_invalid"]
    split = policy.get("split")
    cutoffs = split.get("cutoffs_utc") if isinstance(split, dict) else None
    if not isinstance(cutoffs, dict):
        return [], ["source_verifier_policy_cutoffs_missing"]
    try:
        start = _parse_utc(cutoffs.get("train_start_utc"))
        end = _parse_utc(cutoffs.get("test_end_exclusive_utc"))
    except SourceVerifierError as error:
        return [], [error.code]
    if (start.hour != 0 or start.minute != 0 or start.second != 0
            or start.microsecond != 0 or end.hour != 0 or end.minute != 0
            or end.second != 0 or end.microsecond != 0
            or end <= start):
        return [], ["source_verifier_expected_issue_bounds_invalid"]
    count = (end.date() - start.date()).days
    if count < 1 or count > MAX_EXPECTED_ISSUES:
        return [], ["source_verifier_expected_issue_count_out_of_bounds"]
    expected = [
        (start + timedelta(days=offset)).isoformat(timespec="seconds").replace(
            "+00:00", "Z",
        )
        for offset in range(count)
    ]
    if not isinstance(cutoffs.get("validation_start_utc"), str):
        blockers.append("source_verifier_validation_cutoff_not_frozen")
    return expected, blockers


def _source_ids(lineage: Any) -> dict[str, str]:
    if not isinstance(lineage, dict):
        raise SourceVerifierError("source_verifier_candidate_lineage_missing")
    result: dict[str, str] = {}
    for component in ("gold", "forecast", "historical_weather", "fire_history"):
        record = lineage.get(component)
        source_id = record.get("source_id") if isinstance(record, dict) else None
        if not isinstance(source_id, str) or not source_id:
            raise SourceVerifierError("source_verifier_candidate_source_id_missing")
        result[component] = source_id
    return result


def _read_source_manifest_claim(
    source_reader: Any, component: str, source_id: str,
) -> dict[str, Any]:
    roots = {
        "gold": source_reader.WILDFIRE_ROOT,
        "forecast": source_reader.FORECAST_ROOT,
        "historical_weather": source_reader.WEATHER_HISTORY_ROOT,
        "fire_history": source_reader.FIRE_HISTORY_ROOT,
    }
    if component not in roots:
        raise SourceVerifierError("source_verifier_component_invalid")
    _, raw = _confined_file(
        Path(roots[component]) / source_id / "manifest.json",
        maximum_bytes=MAX_CONTRACT_BYTES,
    )
    try:
        manifest = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    except SourceVerifierError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise SourceVerifierError("source_verifier_source_manifest_invalid") from error
    if not isinstance(manifest, dict):
        raise SourceVerifierError("source_verifier_source_manifest_invalid")
    method: Any = None
    available_at: Any = None
    attestation_sha256: Any = None
    if component in {"historical_weather", "fire_history"}:
        availability = manifest.get("availability")
        if isinstance(availability, dict):
            method = availability.get("availability_method")
            available_at = availability.get("available_at_utc")
            attestation_sha256 = availability.get("attestation_sha256")
    elif component == "forecast":
        availability = manifest.get("availability")
        weather = manifest.get("weather")
        weather = weather if isinstance(weather, dict) else {}
        availability = availability if isinstance(availability, dict) else weather
        method = availability.get("availability_method")
        available_at = availability.get("available_at_utc")
        attestation_sha256 = availability.get("attestation_sha256")
    else:
        availability = manifest.get("availability")
        availability = availability if isinstance(availability, dict) else {}
        method = availability.get("availability_method")
        available_at = availability.get("available_at_utc")
        attestation_sha256 = availability.get("attestation_sha256")
    return {
        "manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "availability_method": method,
        "available_at_utc": available_at,
        "attestation_sha256": attestation_sha256,
    }


def _inspect_candidate_sources(
    group: dict[str, Any], candidate_reader: Any, source_reader: Any,
    expected_feature_sha256: str,
) -> tuple[dict[str, Any], list[str], int]:
    candidate_id = group.get("candidate_id")
    if not isinstance(candidate_id, str):
        raise SourceVerifierError("source_verifier_candidate_id_invalid")
    try:
        _, manifest = candidate_reader.read_candidate_bundle(candidate_id)
    except Exception as error:
        raise SourceVerifierError(
            f"source_verifier_candidate_bundle_rejected:{type(error).__name__}"
        ) from error
    _, current_manifest_bytes = _confined_file(
        candidate_reader.CANDIDATE_ROOT / candidate_id / "manifest.json",
        maximum_bytes=1024 * 1024,
    )
    current_manifest_sha256 = hashlib.sha256(current_manifest_bytes).hexdigest()
    if group.get("candidate_manifest_sha256") != current_manifest_sha256:
        raise SourceVerifierError("source_verifier_candidate_manifest_changed_after_inventory")
    expected_group = {
        "candidate_id": manifest.get("candidate_id"),
        "issue_time_utc": manifest.get("issue_time_utc"),
        "feature_snapshot_id": manifest.get("feature_snapshot_id"),
        "candidate_artifact_sha256": (
            manifest.get("artifact", {}).get("sha256")
            if isinstance(manifest.get("artifact"), dict) else None
        ),
    }
    for field, value in expected_group.items():
        if group.get(field) != value:
            raise SourceVerifierError("source_verifier_candidate_inventory_binding_mismatch")
    lineage = manifest.get("component_lineage")
    ids = _source_ids(lineage)
    source_plan = source_reader.create_source_verification_plan(
        issue_time_utc=manifest.get("issue_time_utc"),
        gold_run_id=ids["gold"],
        forecast_vintage_id=ids["forecast"],
        historical_weather_bundle_id=ids["historical_weather"],
        fire_history_bundle_id=ids["fire_history"],
    )
    if not isinstance(source_plan, dict):
        raise SourceVerifierError("source_verifier_source_plan_invalid")
    blockers: list[str] = []
    if source_plan.get("command") != "combined-v2-source-plan":
        raise SourceVerifierError("source_verifier_source_plan_command_invalid")
    if source_plan.get("issue_time_utc") != manifest.get("issue_time_utc"):
        raise SourceVerifierError("source_verifier_source_plan_issue_time_mismatch")
    if (source_plan.get("contract_id") != FEATURE_CONTRACT_ID
            or source_plan.get("contract_sha256") != expected_feature_sha256):
        raise SourceVerifierError("source_verifier_source_plan_contract_mismatch")
    if source_plan.get("status") != "ready_for_feature_transform":
        blockers.append("source_verifier_source_plan_not_ready")
    plan_execution = source_plan.get("execution")
    if (not isinstance(plan_execution, dict)
            or plan_execution.get("network_requests_performed") is not False
            or plan_execution.get("provider_requests_performed") is not False
            or plan_execution.get("operational_writes_performed") is not False
            or plan_execution.get("feature_rows_built") is not False
            or plan_execution.get("training_ready") is not False
            or plan_execution.get("labels_attached") is not False):
        blockers.append("source_verifier_source_plan_execution_boundary_invalid")
    actual_components = source_plan.get("components")
    if not isinstance(actual_components, dict):
        actual_components = {}
    receipts: dict[str, Any] = {}
    for component in ("gold", "forecast", "historical_weather", "fire_history"):
        claimed = lineage.get(component) if isinstance(lineage, dict) else None
        observed = actual_components.get(component)
        if not isinstance(claimed, dict):
            claimed = {}
        if not isinstance(observed, dict):
            observed = {}
        pin_match = all(
            observed.get(actual_field) == claimed.get(claimed_field)
            for actual_field, claimed_field in (
                ("source_id", "source_id"),
                ("manifest_sha256", "manifest_sha256"),
                ("artifact_sha256", "artifact_sha256"),
            )
        )
        if not pin_match:
            blockers.append(f"source_verifier_{component}_lineage_pin_mismatch")
        source_id = claimed.get("source_id")
        manifest_claim: dict[str, Any] = {}
        if isinstance(source_id, str) and source_id:
            try:
                manifest_claim = _read_source_manifest_claim(
                    source_reader, component, source_id,
                )
            except SourceVerifierError as error:
                blockers.append(error.code)
        if (manifest_claim.get("manifest_sha256")
                != observed.get("manifest_sha256")):
            blockers.append(f"source_verifier_{component}_manifest_recheck_mismatch")
        method_match = (
            isinstance(manifest_claim.get("availability_method"), str)
            and manifest_claim.get("availability_method")
            == claimed.get("availability_method")
        )
        attestation = manifest_claim.get("attestation_sha256")
        attestation_match = (
            isinstance(attestation, str)
            and SHA256_RE.fullmatch(attestation) is not None
            and attestation == claimed.get("attestation_sha256")
        )
        if not method_match:
            blockers.append(
                f"source_verifier_{component}_availability_method_not_bound"
            )
        if not attestation_match:
            blockers.append(
                f"source_verifier_{component}_attestation_hash_not_bound"
            )
        if observed.get("presence") != "present":
            blockers.append(f"source_verifier_{component}_not_present")
        if observed.get("integrity") != "verified":
            blockers.append(f"source_verifier_{component}_local_integrity_not_verified")
        if observed.get("coverage") not in {"complete", "incomplete"}:
            blockers.append(f"source_verifier_{component}_coverage_not_evaluated")
        if component in {"gold", "forecast", "fire_history"} \
                and observed.get("coverage") != "complete":
            blockers.append(f"source_verifier_{component}_coverage_not_complete")
        if observed.get("feature_input_ready") is not True:
            blockers.append(f"source_verifier_{component}_feature_input_not_ready")
        receipts[component] = {
            "source_id": observed.get("source_id"),
            "manifest_sha256": observed.get("manifest_sha256"),
            "artifact_sha256": observed.get("artifact_sha256"),
            "local_presence": observed.get("presence", "absent"),
            "local_integrity": observed.get("integrity", "not_checked"),
            "local_asof_claim": observed.get("asof", "unproven"),
            "asof_trusted": False,
            "local_coverage": observed.get("coverage", "not_evaluated"),
            "candidate_lineage_pin_match": pin_match,
            "source_manifest_rechecked_sha256": manifest_claim.get("manifest_sha256"),
            "source_manifest_availability_method": manifest_claim.get(
                "availability_method",
            ),
            "source_manifest_available_at_utc": manifest_claim.get("available_at_utc"),
            "source_manifest_attestation_sha256": attestation,
            "availability_method_binding_valid": method_match,
            "attestation_hash_binding_valid": attestation_match,
            "candidate_claimed_availability_method": claimed.get("availability_method"),
            "candidate_claimed_attestation_sha256": claimed.get("attestation_sha256"),
            "local_feature_input_ready_claim": observed.get("feature_input_ready") is True,
        }
    plan_blockers = source_plan.get("blockers")
    if isinstance(plan_blockers, list):
        blockers.extend(
            f"source_plan:{item}" for item in plan_blockers
            if isinstance(item, str) and item
        )
    receipt = {
        "issue_time_utc": manifest.get("issue_time_utc"),
        "candidate_id": candidate_id,
        "feature_snapshot_id": manifest.get("feature_snapshot_id"),
        "candidate_manifest_sha256": current_manifest_sha256,
        "candidate_artifact_sha256": group.get("candidate_artifact_sha256"),
        "local_source_plan_status": source_plan.get("status"),
        "components": receipts,
        "source_plan_blockers": list(dict.fromkeys(blockers)),
        "source_asof_verified": False,
        "fire_history_completeness_verified": False,
    }
    execution = source_plan.get("execution")
    rows_scanned = (
        execution.get("parquet_rows_scanned", 0)
        if isinstance(execution, dict) else 0
    )
    if type(rows_scanned) is not int or rows_scanned < 0:
        rows_scanned = 0
    return receipt, list(dict.fromkeys(blockers)), rows_scanned


def verify_local_candidate_sources() -> dict[str, Any]:
    """Re-read local source bindings and return a diagnostic, never authorization.

    The result intentionally cannot be ``verified``: this repository has no
    independently provisioned provider/clock trust anchor or scheduler ledger.
    A complete local scan can establish self-consistency only.
    """
    blockers: list[str] = []
    inventory: dict[str, Any] | None = None
    issue_receipts: list[dict[str, Any]] = []
    expected_issues: list[str] = []
    candidate_issues: list[str] = []
    contract_hashes: dict[str, str] = {}
    policy_status: str | None = None
    local_assessment_status = "blocked"
    source_scans_completed = 0
    source_rows_scanned_total = 0
    groups: list[Any] = []
    dependency_hashes: dict[str, str] = {}
    dependency_modules_loaded = False
    blockers.extend([
        "source_verifier_external_trust_anchor_not_configured",
        "source_verifier_provider_or_clock_attestation_not_independently_validated",
        "source_verifier_expected_issue_run_ledger_not_configured",
        "source_verifier_fire_region_completeness_not_independently_verified",
    ])
    old_flag = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        feature, contract_hashes["feature"] = _read_contract(
            FEATURE_CONTRACT_PATH, FEATURE_CONTRACT_ID,
        )
        policy, contract_hashes["policy"] = _read_contract(POLICY_PATH, POLICY_ID)
        cohort, contract_hashes["cohort"] = _read_contract(COHORT_PATH, COHORT_ID)
        policy_status = policy.get("policy_status")
        if policy_status != "approved_active":
            blockers.append("source_verifier_evaluation_policy_not_active")
        if policy_status == "approved_active" and policy.get("training_allowed") is not True:
            blockers.append("source_verifier_policy_training_not_allowed")
        expected_issues, schedule_blockers = _expected_issue_schedule(feature, policy)
        blockers.extend(schedule_blockers)
        cohort_contracts = cohort.get("contracts")
        if (not isinstance(cohort_contracts, dict)
                or cohort_contracts.get("evaluation_policy_id") != POLICY_ID
                or cohort_contracts.get("evaluation_policy_sha256")
                != contract_hashes["policy"]):
            blockers.append("source_verifier_evaluation_policy_pin_mismatch")
        dependency_hashes, dependency_blockers = _verify_dependency_pins(cohort)
        blockers.extend(dependency_blockers)
        modules: dict[str, Any] = {}
        if not dependency_blockers:
            modules, import_blockers = _load_dependency_modules(dependency_hashes)
            blockers.extend(import_blockers)
            dependency_modules_loaded = not import_blockers
        if not dependency_modules_loaded:
            raise SourceVerifierError("source_verifier_dependency_closure_not_ready")
        candidate_inventory = modules["wildfire_combined_v3_candidate_inventory"]
        candidate_reader = modules["wildfire_combined_v2_candidates"]
        source_reader = modules["wildfire_combined_v2_sources"]
        inventory = candidate_inventory.scan_local_candidate_inventory()
        if not isinstance(inventory, dict):
            raise SourceVerifierError("source_verifier_candidate_inventory_invalid")
        if inventory.get("status") != "computed":
            inventory_blockers = inventory.get("blockers")
            if isinstance(inventory_blockers, list):
                blockers.extend(
                    f"candidate_inventory:{item}" for item in inventory_blockers
                    if isinstance(item, str) and item
                )
            else:
                blockers.append("source_verifier_candidate_inventory_not_computed")
        else:
            raw_groups = inventory.get("candidate_issue_groups")
            groups = raw_groups if isinstance(raw_groups, list) else []
            if not isinstance(raw_groups, list) or len(groups) > MAX_CANDIDATE_ISSUES:
                blockers.append("source_verifier_candidate_issue_count_invalid")
                groups = []
            candidate_issues = [
                item.get("issue_time_utc") for item in groups
                if isinstance(item, dict) and isinstance(item.get("issue_time_utc"), str)
            ]
            expected_set = set(expected_issues)
            candidate_set = set(candidate_issues)
            if len(candidate_set) != len(candidate_issues):
                blockers.append("source_verifier_duplicate_candidate_issue_time")
            missing = sorted(expected_set - candidate_set)
            extra = sorted(candidate_set - expected_set)
            if missing:
                blockers.append("source_verifier_expected_issue_times_missing")
            if extra:
                blockers.append("source_verifier_unexpected_issue_times_present")
            if len(groups) != len(candidate_issues):
                blockers.append("source_verifier_candidate_issue_group_invalid")
            for group in groups:
                if not isinstance(group, dict):
                    blockers.append("source_verifier_candidate_issue_group_invalid")
                    continue
                try:
                    receipt, item_blockers, rows_scanned = _inspect_candidate_sources(
                        group, candidate_reader, source_reader,
                        contract_hashes["feature"],
                    )
                    issue_receipts.append(receipt)
                    blockers.extend(item_blockers)
                    source_scans_completed += 1
                    source_rows_scanned_total += rows_scanned
                except SourceVerifierError as error:
                    blockers.append(error.code)
                except Exception as error:
                    blockers.append(
                        f"source_verifier_issue_scan_failed:{type(error).__name__}"
                    )
        local_assessment_status = (
            "computed"
            if (inventory.get("status") == "computed"
                and source_scans_completed == len(groups))
            else "blocked"
        )
    except SourceVerifierError as error:
        blockers.append(error.code)
    except Exception as error:
        blockers.append(f"source_verifier_preflight_failed:{type(error).__name__}")
    finally:
        sys.dont_write_bytecode = old_flag

    if not expected_issues:
        blockers.append("source_verifier_expected_issue_schedule_unavailable")
    observed_set = set(candidate_issues)
    expected_set = set(expected_issues)
    schedule_matches = bool(expected_issues) and observed_set == expected_set
    if not schedule_matches:
        blockers.append("source_verifier_candidate_schedule_not_complete")
    blockers = list(dict.fromkeys(blockers))
    blocker_overflow_count = max(0, len(blockers) - MAX_DIAGNOSTIC_BLOCKERS)
    blockers = blockers[:MAX_DIAGNOSTIC_BLOCKERS]
    result: dict[str, Any] = {
        "schema_version": 1,
        "verifier_id": VERIFIER_ID,
        "verifier_code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "status": "blocked" if blockers else "computed_unverified",
        "local_assessment_status": local_assessment_status,
        "policy_status": policy_status,
        "contract_sha256": contract_hashes,
        "dependency_code_sha256": dependency_hashes,
        "dependency_modules_loaded": dependency_modules_loaded,
        "candidate_inventory": inventory,
        "candidate_inventory_result_sha256": (
            inventory.get("result_sha256") if isinstance(inventory, dict) else None
        ),
        "candidate_issue_inventory_sha256": (
            inventory.get("candidate_issue_inventory_sha256")
            if isinstance(inventory, dict) else None
        ),
        "expected_issue_count": len(expected_issues),
        "candidate_issue_count": len(candidate_issues),
        "source_issue_scan_count": source_scans_completed,
        "expected_issue_inventory_sha256": hashlib.sha256(
            b"wildfire-combined-v3-expected-issue-inventory-v1\n"
            + _canonical_json(expected_issues)
        ).hexdigest() if expected_issues else None,
        "observed_issue_time_set_sha256": hashlib.sha256(
            b"wildfire-combined-v3-observed-issue-times-v1\n"
            + _canonical_json(sorted(observed_set))
        ).hexdigest(),
        "issue_schedule_matches_policy_draft": schedule_matches,
        "issue_schedule_is_trusted": False,
        "issue_schedule_diagnostics": {
            "missing_issue_count": len(expected_set - observed_set),
            "missing_issue_sample_utc": sorted(expected_set - observed_set)[:20],
            "unexpected_issue_count": len(observed_set - expected_set),
            "unexpected_issue_sample_utc": sorted(observed_set - expected_set)[:20],
            "inventory_unit": "one local candidate bundle per issue time",
            "candidate_inventory_is_complete_only_within_its_local_root": True,
        },
        "blocker_overflow_count": blocker_overflow_count,
        "issue_receipts": issue_receipts,
        "source_asof_verified": False,
        "candidate_inventory_completeness_verified": False,
        "fire_history_completeness_verified": False,
        "trusted_availability_evidence_validated": False,
        "feature_table_authorized": False,
        "training_authorized": False,
        "scoring_authorized": False,
        "blockers": blockers,
        "execution": {
            "network_requests_performed": False,
            "provider_requests_performed": False,
            "writes_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
            "source_rows_scanned": source_rows_scanned_total > 0,
            "source_issue_plans_evaluated": source_scans_completed,
            "source_rows_scanned_count": source_rows_scanned_total,
        },
    }
    result["result_sha256"] = _result_hash(result)
    return result
