"""Read-only readiness inventory for the combined prospective feature contract."""
from __future__ import annotations

import hashlib
import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import wildfire_prospective_contracts as contracts


ROOT = Path(__file__).resolve().parent
DATA_ROOT = ROOT / "data"
REFRESH_ROOT = DATA_ROOT / "wildfire_refresh"
ARCHIVE_ROOT = REFRESH_ROOT / "operational_sources"
CANDIDATE_ROOT = REFRESH_ROOT / "operational_candidates_v3"
HISTORICAL_WEATHER_ROOT = REFRESH_ROOT / "operational_weather_history"
FIRE_HISTORY_ROOT = REFRESH_ROOT / "operational_fire_history"
OUTCOME_ROOT = REFRESH_ROOT / "operational_outcomes"
OBSERVATION_ROOT = REFRESH_ROOT / "operational_observation_evidence"
LABEL_ROOT = REFRESH_ROOT / "operational_settled_labels_v3"
MODEL_ROOT = DATA_ROOT / "wildfire_risk_models" / "operational_v3"
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_PLAN_SCANNED_DIRECTORIES = 512
MAX_PLAN_SCANNED_ENTRIES = 5000
MAX_PLAN_SCANNED_MANIFESTS = 128
MAX_PLAN_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_OUTPUT_SAMPLES = 12
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
COMBINED_V2_CONTRACT = contracts._read_contract(
    contracts.COMBINED_FEATURE_CONTRACT_PATH,
    contracts.COMBINED_FEATURE_CONTRACT_ID,
)


@dataclass
class _PlanScanBudget:
    scanned_directories: int = 0
    scanned_entries: int = 0
    manifests_seen: int = 0
    manifest_bytes_read: int = 0
    truncated: bool = False


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _is_reparse(info: os.stat_result) -> bool:
    return (stat.S_ISLNK(info.st_mode)
            or bool(getattr(info, "st_file_attributes", 0)
                    & REPARSE_POINT_ATTRIBUTE))


def _confined_path(path: Path, field: str) -> Path | None:
    root = ROOT.resolve(strict=True)
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise ValueError(f"{field}_outside_project") from error
    current = root
    for part in relative.parts:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            return None
        if _is_reparse(info):
            raise ValueError(f"{field}_reparse_point_forbidden")
        resolved = current.resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise ValueError(f"{field}_outside_project")
        current = resolved
    return current


def _read_manifest(path: Path) -> tuple[dict[str, Any], str]:
    safe_path = _confined_path(path, "manifest")
    if safe_path is None or not safe_path.is_file():
        raise FileNotFoundError("manifest_missing")
    with safe_path.open("rb") as stream:
        raw = stream.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES:
        raise ValueError("manifest_too_large")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    if not isinstance(value, dict):
        raise ValueError("manifest_object_required")
    return value, hashlib.sha256(raw).hexdigest()


def _manifest_inventory(
    root: Path,
    *,
    max_depth: int,
    budget: _PlanScanBudget,
    expected_feature_contract_id: str | None = None,
) -> dict[str, Any]:
    try:
        safe_root = _confined_path(root, "inventory_root")
    except (OSError, ValueError) as error:
        return {
            "directory_exists": root.exists(),
            "status": "invalid_root",
            "error_code": str(error)[:96],
            "manifest_count": 0,
            "complete_with_artifacts_count": 0,
            "contract_matching_complete_count": 0,
            "failed_count": 0,
            "invalid_count": 0,
            "scan_truncated": False,
            "sample_manifests": [],
        }
    if safe_root is None:
        return {
            "directory_exists": False,
            "status": "missing",
            "manifest_count": 0,
            "complete_with_artifacts_count": 0,
            "contract_matching_complete_count": 0,
            "failed_count": 0,
            "invalid_count": 0,
            "scan_truncated": False,
            "sample_manifests": [],
        }
    if not safe_root.is_dir():
        return {
            "directory_exists": True,
            "status": "not_directory",
            "manifest_count": 0,
            "complete_with_artifacts_count": 0,
            "contract_matching_complete_count": 0,
            "failed_count": 0,
            "invalid_count": 0,
            "scan_truncated": False,
            "sample_manifests": [],
        }
    if budget.truncated:
        return {
            "directory_exists": True,
            "status": "scan_truncated_before_root",
            "manifest_count": 0,
            "complete_with_artifacts_count": 0,
            "contract_matching_complete_count": 0,
            "failed_count": 0,
            "invalid_count": 0,
            "scan_truncated": True,
            "scanned_directory_count": 0,
            "scanned_entry_count": 0,
            "counts_are_manifest_metadata_only": True,
            "feature_contract_match_is_id_only": expected_feature_contract_id is not None,
            "artifact_hashes_verified": False,
            "source_asof_verified": False,
            "semantic_readiness_verified": False,
            "sample_manifests": [],
        }

    start_directories = budget.scanned_directories
    start_entries = budget.scanned_entries
    queue: list[tuple[Path, int]] = [(safe_root, 0)]
    manifests: list[Path] = []
    invalid_count = 0
    scan_truncated = False
    while queue:
        directory, depth = queue.pop(0)
        if budget.scanned_directories >= MAX_PLAN_SCANNED_DIRECTORIES:
            scan_truncated = True
            budget.truncated = True
            break
        budget.scanned_directories += 1
        child_directories: list[Path] = []
        try:
            with os.scandir(directory) as stream:
                for entry in stream:
                    if budget.scanned_entries >= MAX_PLAN_SCANNED_ENTRIES:
                        scan_truncated = True
                        budget.truncated = True
                        break
                    budget.scanned_entries += 1
                    if entry.name == "manifest.json" and entry.is_file(
                        follow_symlinks=False
                    ):
                        if budget.manifests_seen >= MAX_PLAN_SCANNED_MANIFESTS:
                            scan_truncated = True
                            budget.truncated = True
                            break
                        budget.manifests_seen += 1
                        manifests.append(Path(entry.path))
                        continue
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except OSError:
                        invalid_count += 1
                        continue
                    if _is_reparse(info):
                        invalid_count += 1
                        continue
                    if stat.S_ISDIR(info.st_mode) and depth < max_depth:
                        child_directories.append(Path(entry.path))
        except OSError:
            invalid_count += 1
            continue
        if scan_truncated:
            break
        for child in child_directories:
            if budget.scanned_directories + len(queue) >= MAX_PLAN_SCANNED_DIRECTORIES:
                scan_truncated = True
                budget.truncated = True
                break
            queue.append((child, depth + 1))
        if scan_truncated:
            break

    complete_with_artifacts = 0
    contract_matching_complete = 0
    failed = 0
    samples: list[dict[str, Any]] = []
    for manifest_path in manifests:
        try:
            safe_manifest = _confined_path(manifest_path, "manifest")
            if safe_manifest is None or not safe_manifest.is_file():
                raise FileNotFoundError("manifest_missing")
            manifest_size = safe_manifest.stat().st_size
            read_budget = min(manifest_size, MAX_MANIFEST_BYTES + 1)
            if budget.manifest_bytes_read + read_budget > MAX_PLAN_MANIFEST_BYTES:
                scan_truncated = True
                budget.truncated = True
                break
            budget.manifest_bytes_read += read_budget
            manifest, digest = _read_manifest(manifest_path)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError,
                ValueError, RecursionError):
            invalid_count += 1
            if len(samples) < MAX_OUTPUT_SAMPLES:
                samples.append({
                    "path": manifest_path.relative_to(ROOT).as_posix(),
                    "status": "invalid_manifest",
                    "manifest_sha256": None,
                    "artifact_count": None,
                })
            continue
        artifacts = manifest.get("artifacts")
        artifact_count = len(artifacts) if isinstance(artifacts, list) else None
        status = manifest.get("status")
        if status in {"failed", "incomplete", "invalid"}:
            failed += 1
        if status in {"complete", "ready", "published"} and artifact_count:
            complete_with_artifacts += 1
            if (expected_feature_contract_id is None
                    or manifest.get("feature_contract_id") == expected_feature_contract_id):
                contract_matching_complete += 1
        if len(samples) < MAX_OUTPUT_SAMPLES:
            identifier = next((manifest.get(key) for key in (
                "archive_id", "candidate_id", "outcome_id", "bundle_id", "model_id",
            ) if isinstance(manifest.get(key), str)), None)
            samples.append({
                "id": identifier,
                "path": manifest_path.relative_to(ROOT).as_posix(),
                "status": status if isinstance(status, str) else "unknown",
                "manifest_sha256": digest,
                "artifact_count": artifact_count,
                "feature_contract_id": manifest.get("feature_contract_id"),
                "label_contract_id": manifest.get("label_contract_id"),
            })
    return {
        "directory_exists": True,
        "status": "inventory_only",
        "manifest_count": len(manifests),
        "complete_with_artifacts_count": complete_with_artifacts,
        "contract_matching_complete_count": contract_matching_complete,
        "failed_count": failed,
        "invalid_count": invalid_count,
        "scan_truncated": scan_truncated,
        "scanned_directory_count": budget.scanned_directories - start_directories,
        "scanned_entry_count": budget.scanned_entries - start_entries,
        "sample_manifests": samples,
        "counts_are_manifest_metadata_only": True,
        "feature_contract_match_is_id_only": expected_feature_contract_id is not None,
        "artifact_hashes_verified": False,
        "source_asof_verified": False,
        "semantic_readiness_verified": False,
        "scan_limits": {
            "directories_per_plan": MAX_PLAN_SCANNED_DIRECTORIES,
            "entries_per_plan": MAX_PLAN_SCANNED_ENTRIES,
            "manifests_per_plan": MAX_PLAN_SCANNED_MANIFESTS,
            "manifest_bytes_per_file": MAX_MANIFEST_BYTES,
            "manifest_bytes_per_plan": MAX_PLAN_MANIFEST_BYTES,
        },
    }


def _gold_weather_inventory() -> dict[str, Any]:
    feasibility = COMBINED_V2_CONTRACT.get(
        "current_data_feasibility", {}
    )
    artifact_relative = feasibility.get("local_historical_weather_artifact")
    if not isinstance(artifact_relative, str):
        return {"status": "contract_path_missing", "artifact_exists": False}
    artifact_path = Path(artifact_relative)
    if artifact_path.is_absolute() or ".." in artifact_path.parts:
        return {"status": "contract_path_invalid", "artifact_exists": False}
    try:
        artifact = _confined_path(ROOT / artifact_path, "historical_weather_artifact")
    except (OSError, ValueError) as error:
        return {
            "status": "invalid_path",
            "artifact_exists": False,
            "error_code": str(error)[:96],
        }
    if artifact is None or not artifact.is_file():
        return {"status": "missing", "artifact_exists": False}
    gold_run = artifact.parent.parent
    try:
        manifest, manifest_sha = _read_manifest(gold_run / "manifest.json")
    except (OSError, UnicodeDecodeError, json.JSONDecodeError,
            ValueError, RecursionError) as error:
        return {
            "status": "invalid_gold_manifest",
            "artifact_exists": True,
            "error_code": f"{type(error).__name__}:{str(error)[:72]}",
        }
    weather = manifest.get("weather_source")
    weather = weather if isinstance(weather, dict) else {}
    usable = weather.get("operational_usable") is True
    mode = weather.get("mode")
    return {
        "status": "asof_ready_claimed" if usable else "retrospective_only",
        "artifact_exists": True,
        "gold_run_id": manifest.get("run_id"),
        "gold_manifest_sha256": manifest_sha,
        "weather_mode": mode,
        "operational_usable_claim": usable,
        "feature_policy": manifest.get("feature_policy"),
        "artifact_content_hash_verified": False,
    }


def create_plan() -> dict[str, Any]:
    """Inventory local manifests only; never builds features or scores."""
    blockers: list[str] = []
    budget = _PlanScanBudget()
    gold = _gold_weather_inventory()
    source_archives = _manifest_inventory(
        ARCHIVE_ROOT, max_depth=1, budget=budget,
    )
    historical_weather = _manifest_inventory(
        HISTORICAL_WEATHER_ROOT, max_depth=1, budget=budget,
    )
    fire_history = _manifest_inventory(
        FIRE_HISTORY_ROOT, max_depth=1, budget=budget,
    )
    candidates = _manifest_inventory(
        CANDIDATE_ROOT,
        max_depth=1,
        budget=budget,
        expected_feature_contract_id=contracts.COMBINED_FEATURE_CONTRACT_ID,
    )
    outcomes = _manifest_inventory(OUTCOME_ROOT, max_depth=2, budget=budget)
    observation_evidence = _manifest_inventory(
        OBSERVATION_ROOT, max_depth=2, budget=budget,
    )
    label_bundles = _manifest_inventory(LABEL_ROOT, max_depth=1, budget=budget)
    operational_models = _manifest_inventory(
        MODEL_ROOT,
        max_depth=2,
        budget=budget,
        expected_feature_contract_id=contracts.COMBINED_FEATURE_CONTRACT_ID,
    )
    output_contract_audit = contracts.audit_prediction_output_contract(None, None)

    if gold.get("operational_usable_claim") is not True:
        blockers.append("combined_v2_historical_weather_not_asof_ready")
    if source_archives.get("complete_with_artifacts_count", 0) < 1:
        blockers.append("combined_v2_forecast_vintage_missing_or_incomplete")
    if historical_weather.get("complete_with_artifacts_count", 0) < 1:
        blockers.append("combined_v2_historical_weather_snapshot_missing")
    if fire_history.get("complete_with_artifacts_count", 0) < 1:
        blockers.append("combined_v2_firms_fire_history_asof_snapshot_not_demonstrated")
    if label_bundles.get("complete_with_artifacts_count", 0) < 1:
        blockers.append("combined_v2_settled_labels_missing")
    if candidates.get("contract_matching_complete_count", 0) < 1:
        blockers.append("combined_v2_candidate_missing")
    if operational_models.get("contract_matching_complete_count", 0) < 1:
        blockers.append("combined_v2_operational_model_missing")
    if contracts.FEATURE_CONTRACT_ID != contracts.COMBINED_FEATURE_CONTRACT_ID:
        blockers.append("combined_v2_builder_trainer_scorer_not_integrated")
    if any(item.get("invalid_count", 0) or item.get("scan_truncated") for item in (
        source_archives, historical_weather, fire_history, candidates, outcomes,
        observation_evidence, label_bundles, operational_models,
    )):
        blockers.append("combined_v2_local_inventory_incomplete_or_invalid")
    blockers.extend(output_contract_audit.get("blockers", []))
    blockers.append("combined_v2_inventory_does_not_verify_artifact_hashes_or_asof_eligibility")

    return {
        "schema_version": 1,
        "command": "combined-v2-plan",
        "status": "blocked" if blockers else "inventory_complete_execution_disabled",
        "contract": {
            "feature_contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
            "feature_contract_sha256": contracts._sha256(
                contracts.COMBINED_FEATURE_CONTRACT_PATH
            ),
            "contract_status": COMBINED_V2_CONTRACT.get("status"),
            "predictor_count": COMBINED_V2_CONTRACT.get("predictor_count"),
            "active_pipeline_feature_contract_id": contracts.FEATURE_CONTRACT_ID,
        },
        "inventory_scan": {
            "limits": {
                "directories_per_plan": MAX_PLAN_SCANNED_DIRECTORIES,
                "entries_per_plan": MAX_PLAN_SCANNED_ENTRIES,
                "manifests_per_plan": MAX_PLAN_SCANNED_MANIFESTS,
                "manifest_bytes_per_file": MAX_MANIFEST_BYTES,
                "manifest_bytes_per_plan": MAX_PLAN_MANIFEST_BYTES,
            },
            "usage": {
                "directories": budget.scanned_directories,
                "entries": budget.scanned_entries,
                "manifests": budget.manifests_seen,
                "manifest_bytes_read": budget.manifest_bytes_read,
            },
            "truncated": budget.truncated,
        },
        "local_inputs": {
            "historical_weather_gold": gold,
            "historical_weather_snapshots": historical_weather,
            "forecast_source_archives": source_archives,
            "fire_history_snapshots": fire_history,
            "candidate_bundles": candidates,
            "outcome_bundles": outcomes,
            "observation_evidence_bundles": observation_evidence,
            "settled_label_bundles": label_bundles,
            "operational_models": operational_models,
            "legacy_v1_candidates_are_not_eligible": True,
            "legacy_v1_models_are_not_eligible": True,
            "post_target_outcomes_or_positive_only_evidence_are_not_fire_history": True,
            "artifact_hashes_verified": False,
            "asof_eligibility_verified": False,
            "label_maturity_or_negative_opportunity_verified": False,
        },
        "acceptance": {
            "training_ready": False,
            "scoring_ready": False,
            "forecast_accepted": False,
        },
        "output_contract_audit": output_contract_audit,
        "blockers": blockers,
        "execution": {
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "scores_written": 0,
            "writes_performed": False,
            "published_output": False,
        },
    }
