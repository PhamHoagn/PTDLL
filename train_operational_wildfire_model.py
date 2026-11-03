"""Train an operational wildfire model from a verified settled-label bundle.

This module never downloads data or assigns labels. The default CLI mode only
reads local files and plans; training and artifact writes require ``--execute``.

Settled-label bundle v1 (no producer currently materializes this contract):
* manifest.json pins the current feature/label contracts, the settled-label
  Parquet, a maturity proof manifest, positive-proof Parquet, opportunity-proof
  Parquet, and one candidate/outcome lineage record per source vintage.
* settled_labels.parquet contains the contract key, target-window bounds, four
  label-contract columns, source and proof-manifest hashes, and row/window-
  specific maturity, positive, and opportunity proof IDs and hashes.
* maturity_proofs.parquet, positive_proofs.parquet, and opportunity_proofs.parquet
  are keyed by the contract key and target window. Each row has a canonical
  SHA-256 over its normalized evidence fields; labels reference that row hash.
  Negative labels must reference a verified, complete opportunity row.
* maturity_proof_manifest.json identifies the independently reviewed verifier,
  its code hash, provider_maturity_verified=true, label_vintage_id, and an
  outcome-manifest hash for each source vintage. Its VIIRS product provenance
  must pin the approved fire/geolocation product short names and versions plus
  the QA-policy and NASA-guide hashes. These pins identify interpretation;
  raw fire-mask/QA counts never by themselves prove observation opportunity.

The bundle is not considered trusted until its verifier ID and code hash match
the versioned evaluation policy. The checked-in policy deliberately has no
approved verifier hash, so it blocks execution by default. An activated verifier
must support ``--verify-bundle <path> --offline --read-only`` and emit its
independent result and input hashes as JSON. This trainer reruns that verifier;
unsigned bundle claims alone are not accepted.

The run identity is the full domain-versioned SHA-256 over input, policy,
contract, verifier/QA, code, dependency-environment, seed, and model-config
pins. A separate holdout registry reserves cohorts before fitting and prevents
test-window reuse across generations. Atomic final-directory creation prevents
overwriting an existing run. The policy remains inactive until real
maturity/observability evidence and its independent verifier are reviewed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from importlib.metadata import PackageNotFoundError, version as package_version
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd

from wildfire_prospective_contracts import (
    FEATURE_CONTRACT_ID,
    FEATURE_CONTRACT_SHA256,
    LABEL_CONTRACT_ID,
    LABEL_CONTRACT_SHA256,
    PREDICTOR_COLUMNS,
    candidate_matches_contract,
)


ROOT = Path(__file__).resolve().parent
POLICY_PATH = ROOT / "contracts" / "operational_wildfire_evaluation_policy_v1.json"
LABEL_BUNDLE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_settled_labels"
CANDIDATE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_candidates"
OUTCOME_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_outcomes"
MODEL_ROOT = ROOT / "data" / "wildfire_risk_models" / "operational"
HOLDOUT_REGISTRY_PATH = (
    ROOT / "data" / "wildfire_risk_models" / "operational_holdout_registry.sqlite3"
)
MAX_LABEL_BUNDLE_SCAN = 512
MAX_LABEL_MANIFEST_BYTES = 512 * 1024
MAX_COMPLETED_RUN_MANIFEST_BYTES = 1024 * 1024
MAX_COMPLETED_RUN_METADATA_BYTES = 4 * 1024 * 1024
KEYS = ("grid_id", "issue_time_utc", "source_vintage_id")
UTC = timezone.utc
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
LABEL_STATES = {"positive_settled": 1, "negative_settled": 0, "unknown": None}
LABEL_COLUMNS = (
    *KEYS,
    "target_start_utc", "target_end_exclusive_utc",
    "label_detection_any", "label_status", "label_available_at_utc",
    "label_vintage_id", "candidate_manifest_sha256",
    "candidate_artifact_sha256", "outcome_manifest_sha256",
    "maturity_proof_manifest_sha256", "positive_proof_id",
    "maturity_proof_id", "maturity_proof_sha256", "positive_proof_sha256",
    "opportunity_proof_id", "opportunity_proof_sha256",
)
MATURITY_COLUMNS = (
    *KEYS, "target_start_utc", "target_end_exclusive_utc", "proof_id",
    "provider_maturity_verified", "label_available_at_utc",
    "provider_maturity_evidence_sha256",
    "outcome_manifest_sha256", "proof_artifact_path", "proof_artifact_sha256",
    "evidence_artifact_path", "evidence_artifact_sha256", "proof_sha256",
)
OPPORTUNITY_COLUMNS = (
    *KEYS, "target_start_utc", "target_end_exclusive_utc",
    "proof_id", "outcome_manifest_sha256", "opportunity_complete", "proof_artifact_path",
    "proof_artifact_sha256", "evidence_artifact_path", "evidence_artifact_sha256",
    "proof_sha256",
)
POSITIVE_COLUMNS = (
    *KEYS, "target_start_utc", "target_end_exclusive_utc", "proof_id",
    "outcome_manifest_sha256",
    "qualifying_observation_count", "spatial_checks_verified",
    "proof_artifact_path", "proof_artifact_sha256", "evidence_artifact_path",
    "evidence_artifact_sha256", "proof_sha256",
)
MATURITY_ARTIFACT_NAME = "maturity_proofs.parquet"
PROOF_MANIFEST_NAME = "maturity_proof_manifest.json"
LABEL_ARTIFACT_NAME = "settled_labels.parquet"
OPPORTUNITY_ARTIFACT_NAME = "opportunity_proofs.parquet"
POSITIVE_ARTIFACT_NAME = "positive_proofs.parquet"
MATURITY_HASH_FIELDS = tuple(column for column in MATURITY_COLUMNS if column != "proof_sha256")
OPPORTUNITY_HASH_FIELDS = tuple(column for column in OPPORTUNITY_COLUMNS if column != "proof_sha256")
POSITIVE_HASH_FIELDS = tuple(column for column in POSITIVE_COLUMNS if column != "proof_sha256")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_proof_hash(row: pd.Series, fields: tuple[str, ...]) -> str:
    payload: dict[str, Any] = {}
    for field in fields:
        if field in row.index:
            value = row[field]
        elif field in KEYS and isinstance(row.name, tuple):
            value = row.name[KEYS.index(field)]
        else:
            raise ValueError(f"proof_field_missing:{field}")
        if isinstance(value, pd.Timestamp):
            if value.tzinfo is None or value.utcoffset() != timedelta(0):
                raise ValueError("proof_timestamp_must_be_explicit_utc")
            payload[field] = value.tz_convert("UTC").isoformat()
        elif isinstance(value, (bool, np.bool_)):
            payload[field] = bool(value)
        elif isinstance(value, (int, np.integer)):
            payload[field] = int(value)
        elif isinstance(value, (float, np.floating)):
            if not math.isfinite(float(value)):
                raise ValueError("proof_numeric_value_nonfinite")
            payload[field] = float(value)
        elif isinstance(value, str):
            payload[field] = value
        else:
            raise ValueError(f"proof_field_type_unsupported:{field}")
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not ID_RE.fullmatch(value):
        raise ValueError(f"{field}_invalid")
    return value


def _is_schema_v1(value: Any) -> bool:
    """Require an integer schema marker; bool must not compare equal to 1."""
    return type(value) is int and value == 1


def _json_object_without_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Reject ambiguous objects before trusted artifact fields are interpreted."""
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("json_duplicate_key")
        value[key] = item
    return value


def _read_json(
    path: Path, code: str, *, max_bytes: int | None = None,
) -> dict[str, Any]:
    try:
        if max_bytes is None:
            raw = path.read_bytes()
        else:
            with path.open("rb") as stream:
                raw = stream.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise ValueError(code)
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_json_object_without_duplicate_keys,
        )
    except (OSError, UnicodeDecodeError, ValueError, RecursionError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _confined(root: Path, path: Path, field: str, must_exist: bool = True) -> Path:
    resolved_root = root.resolve()
    resolved = path.resolve()
    if not resolved.is_relative_to(resolved_root) or resolved == resolved_root:
        raise ValueError(f"{field}_path_outside_root")
    if must_exist and not resolved.is_file():
        raise FileNotFoundError(f"{field}_missing")
    return resolved


def _manifest_artifact(
    manifest: dict[str, Any], name: str, base_dir: Path, field: str,
) -> tuple[Path, dict[str, Any]]:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list):
        raise ValueError(f"{field}_artifact_inventory_missing")
    matches = [item for item in artifacts if isinstance(item, dict)
               and item.get("path") == name]
    if len(matches) != 1:
        raise ValueError(f"{field}_artifact_reference_invalid")
    item = matches[0]
    path = _confined(base_dir, base_dir / name, field)
    expected = item.get("sha256")
    if not isinstance(expected, str) or not SHA256_RE.fullmatch(expected):
        raise ValueError(f"{field}_sha256_invalid")
    if _sha256(path) != expected:
        raise ValueError(f"{field}_sha256_mismatch")
    if item.get("bytes") != path.stat().st_size:
        raise ValueError(f"{field}_byte_count_mismatch")
    return path, item


def _utc_series(values: pd.Series, field: str, *, nullable: bool = False) -> pd.Series:
    parsed: list[pd.Timestamp | pd.NaT] = []
    for value in values:
        if pd.isna(value):
            if nullable:
                parsed.append(pd.NaT)
                continue
            raise ValueError(f"{field}_missing")
        try:
            item = pd.Timestamp(value)
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError(f"{field}_invalid") from error
        if item.tzinfo is None or item.utcoffset() != timedelta(0):
            raise ValueError(f"{field}_must_be_explicit_utc")
        parsed.append(item.tz_convert("UTC"))
    return pd.Series(pd.DatetimeIndex(parsed), index=values.index)


def _require_columns(frame: pd.DataFrame, required: tuple[str, ...], field: str) -> None:
    missing = set(required).difference(frame.columns)
    if missing:
        raise ValueError(f"{field}_columns_missing:{','.join(sorted(missing))}")


def _explicit_utc(value: Any, field: str) -> pd.Timestamp:
    if not isinstance(value, str):
        raise ValueError(f"{field}_must_be_iso_utc")
    try:
        parsed = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_explicit_utc")
    return parsed.tz_convert("UTC")


def _verify_policy_pin(root: Path, relative_path: Any, expected_sha: Any,
                       field: str) -> Path:
    if (not isinstance(relative_path, str) or not relative_path
            or Path(relative_path).is_absolute()
            or ".." in Path(relative_path).parts
            or not isinstance(expected_sha, str)
            or not SHA256_RE.fullmatch(expected_sha)):
        raise ValueError(f"{field}_pin_not_configured")
    path = _confined(root, root / relative_path, field)
    if _sha256(path) != expected_sha:
        raise ValueError(f"{field}_sha256_mismatch")
    return path


def _validate_policy(policy: dict[str, Any], project_root: Path = ROOT) -> None:
    expected_top_level = {
        "schema_version", "policy_id", "policy_status", "feature_contract_id", "label_contract_id",
        "split", "class_support", "training", "viirs_qa_provenance",
        "trusted_settlement_verifier",
    }
    if (set(policy) != expected_top_level
            or not isinstance(policy.get("schema_version"), int)
            or isinstance(policy.get("schema_version"), bool)
            or policy.get("schema_version") != 1
            or policy.get("policy_id") != "operational_wildfire_evaluation_policy_v1"
            or policy.get("policy_status") != "active"
            or policy.get("feature_contract_id") != FEATURE_CONTRACT_ID
            or policy.get("label_contract_id") != LABEL_CONTRACT_ID):
        raise ValueError("evaluation_policy_inactive_or_contract_mismatch")
    split = policy.get("split")
    if (not isinstance(split, dict)
            or set(split) != {
                "unit", "ordering", "partition_order", "cutoffs_utc", "cutoff_policy",
                "minimum_groups_per_partition", "target_window_hours",
                "purge_cross_boundary_target_windows",
                "require_non_overlapping_target_windows_between_partitions",
            }
            or split.get("unit") != "issue_time_utc; all source vintages at one issue time stay together"
            or split.get("ordering") != "chronological_ascending"
            or tuple(split.get("partition_order", ()))
            != ("train", "calibration", "validation", "test")
            or split.get("cutoff_policy") != (
                "freeze explicit UTC cutoffs per evaluation generation; never move a prior "
                "test vintage into training"
            )
            or not isinstance(split.get("minimum_groups_per_partition"), int)
            or isinstance(split.get("minimum_groups_per_partition"), bool)
            or split["minimum_groups_per_partition"] < 3
            or split.get("target_window_hours") != 24
            or split.get("purge_cross_boundary_target_windows") is not True
            or split.get("require_non_overlapping_target_windows_between_partitions") is not True):
        raise ValueError("evaluation_policy_split_invalid")
    cutoffs = split.get("cutoffs_utc")
    cutoff_names = ("calibration_start_utc", "validation_start_utc", "test_start_utc")
    if not isinstance(cutoffs, dict) or set(cutoffs) != set(cutoff_names):
        raise ValueError("evaluation_policy_cutoffs_invalid")
    parsed_cutoffs = [_explicit_utc(cutoffs[name], name) for name in cutoff_names]
    if not parsed_cutoffs[0] < parsed_cutoffs[1] < parsed_cutoffs[2]:
        raise ValueError("evaluation_policy_cutoffs_not_increasing")
    support = policy.get("class_support")
    if (not isinstance(support, dict)
            or set(support) != {
                "minimum_positive_rows_per_partition", "minimum_negative_rows_per_partition",
                "minimum_positive_issue_groups_per_partition",
                "minimum_negative_issue_groups_per_partition",
                "minimum_positive_issue_dates_per_partition",
                "minimum_negative_issue_dates_per_partition",
                "minimum_positive_iso_weeks_per_partition",
                "minimum_negative_iso_weeks_per_partition",
                "training_negatives_must_be_at_least_training_positives",
            }
            or any(not isinstance(support.get(key), int)
                   or isinstance(support.get(key), bool) or support[key] < 1
                   for key in ("minimum_positive_rows_per_partition",
                               "minimum_negative_rows_per_partition",
                               "minimum_positive_issue_groups_per_partition",
                               "minimum_negative_issue_groups_per_partition",
                               "minimum_positive_issue_dates_per_partition",
                               "minimum_negative_issue_dates_per_partition",
                               "minimum_positive_iso_weeks_per_partition",
                               "minimum_negative_iso_weeks_per_partition"))
            or support.get("minimum_positive_rows_per_partition", 0) < 21
            or support.get("minimum_negative_rows_per_partition", 0) < 21
            or support.get("minimum_positive_issue_groups_per_partition", 0) < 21
            or support.get("minimum_negative_issue_groups_per_partition", 0) < 21
            or support.get("minimum_positive_issue_dates_per_partition", 0) < 21
            or support.get("minimum_negative_issue_dates_per_partition", 0) < 21
            or support.get("minimum_positive_iso_weeks_per_partition", 0) < 3
            or support.get("minimum_negative_iso_weeks_per_partition", 0) < 3
            or support.get("training_negatives_must_be_at_least_training_positives") is not True):
        raise ValueError("evaluation_policy_class_support_not_configured_or_invalid")
    training = policy.get("training")
    deployment_status = (
        training.get("deployment_status") if isinstance(training, dict) else None
    )
    operational_use_allowed = (
        training.get("operational_use_allowed") if isinstance(training, dict) else None
    )
    deployment_policy_pair_valid = (
        (deployment_status == "research_only_not_deployment_ready"
         and operational_use_allowed is False)
        or (deployment_status == "approved_for_operational_use"
            and operational_use_allowed is True)
    )
    if (not isinstance(training, dict)
            or set(training) != {
                "model_candidates", "random_seed", "selection_metric",
                "probability_calibration", "deployment_status",
                "operational_use_allowed", "unknown_label_policy",
            }
            or training.get("model_candidates") != ["lr", "rf"]
            or not isinstance(training.get("random_seed"), int)
            or isinstance(training.get("random_seed"), bool)
            or training.get("random_seed") != 42
            or training.get("selection_metric") != "validation_average_precision"
            or training.get("probability_calibration") != "sigmoid_on_calibration_partition"
            or training.get("unknown_label_policy") != "exclude_and_record_count"
            or not deployment_policy_pair_valid):
        raise ValueError("evaluation_policy_training_invalid")
    verifier = policy.get("trusted_settlement_verifier")
    if (not isinstance(verifier, dict)
            or set(verifier) != {"verifier_id", "verifier_code_path", "verifier_code_sha256", "activation"}
            or not isinstance(verifier.get("verifier_id"), str)
            or not verifier["verifier_id"].strip()
            or verifier.get("activation") != "independently_reviewed_and_pinned"):
        raise ValueError("trusted_settlement_verifier_not_pinned")
    _verify_policy_pin(project_root, verifier.get("verifier_code_path"),
                       verifier.get("verifier_code_sha256"), "trusted_settlement_verifier")
    viirs = policy.get("viirs_qa_provenance")
    if (not isinstance(viirs, dict)
            or set(viirs) != {
                "qa_policy_id", "qa_policy_path", "qa_policy_sha256",
                "product_guide_path", "product_guide_sha256", "allowed_product_pairs",
                "interpretation_limit",
            }
            or not isinstance(viirs.get("qa_policy_id"), str)
            or not viirs["qa_policy_id"].strip()
            or viirs.get("interpretation_limit") != (
                "source provenance only; raw class and QA counts do not establish "
                "per-cell observation opportunity"
            )):
        raise ValueError("viirs_qa_policy_or_product_guide_not_pinned")
    _verify_policy_pin(project_root, viirs.get("qa_policy_path"),
                       viirs.get("qa_policy_sha256"), "viirs_qa_policy")
    _verify_policy_pin(project_root, viirs.get("product_guide_path"),
                       viirs.get("product_guide_sha256"), "viirs_product_guide")
    allowed_pairs = viirs.get("allowed_product_pairs")
    expected_pairs = [
        ("VJ114", "002", "VJ103MODLL", "021"),
        ("VJ214", "002", "VJ203MODLL", "021"),
    ]
    actual_pairs = [(
        item.get("fire_product_short_name"), item.get("fire_product_version"),
        item.get("geolocation_product_short_name"), item.get("geolocation_product_version"),
    ) for item in allowed_pairs if isinstance(item, dict)] if isinstance(allowed_pairs, list) else []
    if len(actual_pairs) != 2 or set(actual_pairs) != set(expected_pairs):
        raise ValueError("viirs_product_version_allowlist_invalid")


def _load_policy(path: Path = POLICY_PATH) -> tuple[dict[str, Any], str]:
    policy = _read_json(path, "evaluation_policy_invalid")
    _validate_policy(policy)
    return policy, _sha256(path)


class VerificationRunError(RuntimeError):
    def __init__(self, message: str, writes_performed: bool | None):
        super().__init__(message)
        self.writes_performed = writes_performed


class ModelTrainingError(RuntimeError):
    def __init__(self, message: str, writes_performed: bool,
                 trainer_invoked: bool = False):
        super().__init__(message)
        self.writes_performed = writes_performed
        self.trainer_invoked = trainer_invoked


@dataclass(frozen=True)
class TrainingRunResult:
    status: str
    path: Path
    training_key: str
    writes_performed: bool
    blocker: str | None = None
    trainer_invoked: bool = False


def _canonical_domain_hash(domain: str, payload: dict[str, Any]) -> str:
    """Hash canonical JSON with an explicit, versioned domain separator."""
    encoded = json.dumps(
        {"domain": domain, "payload": payload}, sort_keys=True,
        separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _runtime_dependency_snapshot() -> dict[str, Any]:
    distributions = (
        "joblib", "numpy", "pandas", "pyarrow", "scikit-learn", "scipy",
        "threadpoolctl",
    )
    try:
        installed = {name: package_version(name) for name in distributions}
    except PackageNotFoundError as error:
        raise ValueError("training_key_runtime_dependency_version_missing") from error
    return {
        "requirements_file_path": "requirements.txt",
        "requirements_file_sha256": _sha256(ROOT / "requirements.txt"),
        "requirements_file_resolution": (
            "range-based declarations; exact installed versions captured here"
        ),
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "system": platform.system(),
        "machine": platform.machine(),
        "installed_distributions": installed,
    }


def _training_key_payload(
    inputs: dict[str, Any], policy: dict[str, Any], policy_sha256: str,
    seed: int, worker_count: int, code_hashes: dict[str, str] | None = None,
    dependency_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build complete input/config identity; paths alone never establish identity."""
    input_hash_names = (
        "label_manifest_sha256", "label_artifact_sha256",
        "maturity_proof_manifest_sha256", "maturity_proofs_sha256",
        "opportunity_proof_sha256", "positive_proof_sha256",
    )
    input_hashes = {name: inputs.get(name) for name in input_hash_names}
    if any(not isinstance(value, str) or not SHA256_RE.fullmatch(value)
           for value in input_hashes.values()):
        raise ValueError("training_key_input_hash_missing_or_invalid")
    if not isinstance(policy_sha256, str) or not SHA256_RE.fullmatch(policy_sha256):
        raise ValueError("training_key_policy_hash_invalid")
    if (not isinstance(seed, int) or isinstance(seed, bool) or seed < 0
            or not isinstance(worker_count, int) or isinstance(worker_count, bool)
            or worker_count < 1):
        raise ValueError("training_key_model_configuration_invalid")
    lineage = inputs.get("source_lineage")
    lineage_hash_names = (
        "candidate_manifest_sha256", "candidate_artifact_sha256",
        "outcome_manifest_sha256", "outcome_artifact_set_sha256",
    )
    if not isinstance(lineage, dict) or not lineage:
        raise ValueError("training_key_source_lineage_missing")
    normalized_lineage: dict[str, dict[str, str]] = {}
    for vintage, hashes in sorted(lineage.items()):
        safe_vintage = _safe_id(vintage, "training_key_source_vintage")
        if (not isinstance(hashes, dict)
                or any(not isinstance(hashes.get(name), str)
                       or not SHA256_RE.fullmatch(hashes[name])
                       for name in lineage_hash_names)):
            raise ValueError("training_key_source_lineage_invalid")
        normalized_lineage[safe_vintage] = {
            name: hashes[name] for name in lineage_hash_names
        }
    verifier = policy["trusted_settlement_verifier"]
    viirs = policy["viirs_qa_provenance"]
    verifier_sha = verifier.get("verifier_code_sha256")
    qa_sha = viirs.get("qa_policy_sha256")
    guide_sha = viirs.get("product_guide_sha256")
    if any(not isinstance(value, str) or not SHA256_RE.fullmatch(value)
           for value in (verifier_sha, qa_sha, guide_sha)):
        raise ValueError("training_key_trust_pin_missing_or_invalid")
    code_hashes = code_hashes or {
        "trainer_sha256": _sha256(Path(__file__).resolve()),
        "model_module_sha256": _sha256(ROOT / "wildfire_risk_model.py"),
        "calibration_module_sha256": _sha256(ROOT / "wildfire_risk_calibration.py"),
        "holdout_registry_sha256": _sha256(ROOT / "wildfire_holdout_registry.py"),
    }
    if (set(code_hashes) != {
            "trainer_sha256", "model_module_sha256", "calibration_module_sha256",
            "holdout_registry_sha256"}
            or any(not isinstance(value, str) or not SHA256_RE.fullmatch(value)
                   for value in code_hashes.values())):
        raise ValueError("training_key_code_hash_invalid")
    if dependency_snapshot is None:
        dependency_snapshot = _runtime_dependency_snapshot()
    if (set(dependency_snapshot) != {
            "requirements_file_path", "requirements_file_sha256",
            "requirements_file_resolution", "python_version", "python_implementation",
            "system", "machine", "installed_distributions"}
            or dependency_snapshot.get("requirements_file_path") != "requirements.txt"
            or not isinstance(dependency_snapshot.get("requirements_file_sha256"), str)
            or not SHA256_RE.fullmatch(dependency_snapshot["requirements_file_sha256"])
            or dependency_snapshot.get("requirements_file_resolution") != (
                "range-based declarations; exact installed versions captured here"
            )
            or not isinstance(dependency_snapshot.get("python_version"), str)
            or not isinstance(dependency_snapshot.get("python_implementation"), str)
            or not isinstance(dependency_snapshot.get("system"), str)
            or not isinstance(dependency_snapshot.get("machine"), str)
            or not isinstance(dependency_snapshot.get("installed_distributions"), dict)
            or not dependency_snapshot["installed_distributions"]
            or any(not isinstance(name, str) or not isinstance(value, str)
                   or not value.strip() for name, value in
                   dependency_snapshot["installed_distributions"].items())):
        raise ValueError("training_key_dependency_snapshot_invalid")
    generation = {
        "generation_protocol": "wildfire_fixed_utc_grouped_24h_purged_v1",
        "policy_id": policy["policy_id"],
        "cutoffs_utc": policy["split"]["cutoffs_utc"],
    }
    generation_id = _canonical_domain_hash(
        "wildfire-evaluation-generation-v1", generation
    )
    return {
        "key_schema": "wildfire-operational-training-key-v1",
        "evaluation_generation_id": generation_id,
        "inputs": {
            **input_hashes,
            "source_lineage": normalized_lineage,
        },
        "policy": {
            "policy_id": policy["policy_id"],
            "policy_sha256": policy_sha256,
            "split": policy["split"],
            "class_support": policy["class_support"],
        },
        "contracts": {
            "feature_contract_id": FEATURE_CONTRACT_ID,
            "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
            "label_contract_id": LABEL_CONTRACT_ID,
            "label_contract_sha256": LABEL_CONTRACT_SHA256,
        },
        "trust_pins": {
            "verifier_id": verifier.get("verifier_id"),
            "verifier_code_path": verifier.get("verifier_code_path"),
            "verifier_code_sha256": verifier_sha,
            "qa_policy_id": viirs.get("qa_policy_id"),
            "qa_policy_path": viirs.get("qa_policy_path"),
            "qa_policy_sha256": qa_sha,
            "product_guide_path": viirs.get("product_guide_path"),
            "product_guide_sha256": guide_sha,
            "allowed_product_pairs": viirs.get("allowed_product_pairs"),
        },
        "model_config": {
            "training": policy["training"],
            "predictor_columns": list(PREDICTOR_COLUMNS),
            "seed": seed,
            "worker_count": worker_count,
        },
        "code_hashes": code_hashes,
        "dependencies": dependency_snapshot,
    }


def _training_key(payload: dict[str, Any]) -> str:
    return _canonical_domain_hash("wildfire-operational-training-key-v1", payload)


def _holdout_rows(frame: pd.DataFrame) -> list[dict[str, str]]:
    """Serialize validated split rows to canonical registry identities."""
    required = (
        "grid_id", "issue_time_utc", "source_vintage_id",
        "target_start_utc", "target_end_exclusive_utc",
    )
    if not set(required) <= set(frame.columns) or frame.empty:
        raise ValueError("holdout_rows_missing_or_empty")
    rows: list[dict[str, str]] = []
    for values in frame[list(required)].itertuples(index=False, name=None):
        grid_id, issue, vintage, target_start, target_end = values
        if pd.isna(grid_id) or pd.isna(vintage):
            raise ValueError("holdout_row_identity_missing")
        timestamps: list[str] = []
        for value in (issue, target_start, target_end):
            stamp = pd.Timestamp(value)
            if stamp.tzinfo is None:
                raise ValueError("holdout_timestamp_timezone_missing")
            timestamps.append(
                stamp.tz_convert("UTC").isoformat(timespec="microseconds")
                .replace("+00:00", "Z")
            )
        rows.append({
            "grid_id": str(grid_id),
            "issue_time_utc": timestamps[0],
            "source_vintage_id": str(vintage),
            "target_start_utc": timestamps[1],
            "target_end_exclusive_utc": timestamps[2],
        })
    return rows


def _holdout_identity(
    data: pd.DataFrame, masks: dict[str, np.ndarray], inputs: dict[str, Any],
) -> tuple[list[dict[str, str]], list[dict[str, str]], str]:
    import wildfire_holdout_registry

    current_rows = _holdout_rows(data)
    test_rows = _holdout_rows(data.loc[masks["test"]])
    digest = wildfire_holdout_registry.cohort_sha256(
        test_rows, inputs["source_lineage"]
    )
    return current_rows, test_rows, digest


def _completed_run_blocker(
    run_dir: Path, training_key: str, expected_payload: dict[str, Any],
    holdout_cohort_sha256: str,
) -> str | None:
    """Return a fail-closed reason unless manifest and every expected file verify."""
    try:
        model_root = MODEL_ROOT.resolve()
        resolved_run = run_dir.resolve(strict=True)
        if (not resolved_run.is_relative_to(model_root)
                or resolved_run == model_root or not resolved_run.is_dir()):
            return "completed_run_path_invalid"
        manifest_path = _confined(
            resolved_run, resolved_run / "manifest.json", "completed_run_manifest"
        )
        manifest = _read_json(
            manifest_path, "completed_run_manifest_invalid",
            max_bytes=MAX_COMPLETED_RUN_MANIFEST_BYTES,
        )
        model_config = expected_payload.get("model_config")
        expected_training = (
            model_config.get("training") if isinstance(model_config, dict) else None
        )
        if not isinstance(expected_training, dict):
            return "completed_run_training_policy_missing"
        if (not _is_schema_v1(manifest.get("schema_version"))
                or manifest.get("status") != "complete"
                or manifest.get("training_ready") is not True
                or manifest.get("trainer_invoked") is not True
                or manifest.get("provider_requests_performed") is not False
                or manifest.get("model_run_id") != resolved_run.name
                or manifest.get("training_key") != training_key
                or manifest.get("training_key_payload") != expected_payload
                or _training_key(manifest.get("training_key_payload", {})) != training_key
                or manifest.get("evaluation_generation_id")
                   != expected_payload["evaluation_generation_id"]
                or manifest.get("holdout_cohort_sha256") != holdout_cohort_sha256
                or manifest.get("feature_contract_id") != FEATURE_CONTRACT_ID
                or manifest.get("feature_contract_sha256") != FEATURE_CONTRACT_SHA256
                or manifest.get("label_contract_id") != LABEL_CONTRACT_ID
                or manifest.get("label_contract_sha256") != LABEL_CONTRACT_SHA256
                or manifest.get("policy_id") != expected_payload["policy"]["policy_id"]
                or manifest.get("policy_sha256") != expected_payload["policy"]["policy_sha256"]
                or manifest.get("deployment_status")
                   != expected_training.get("deployment_status")
                or manifest.get("operational_use_allowed")
                   is not expected_training.get("operational_use_allowed")
                or manifest.get("label_manifest_sha256")
                   != expected_payload["inputs"]["label_manifest_sha256"]):
            return "completed_run_identity_mismatch"
        expected_names = {
            "selection_locked_before_test.json", "heldout_test.parquet",
            "model.joblib", "report.json",
        }
        artifact_records = manifest.get("artifacts")
        if not isinstance(artifact_records, dict) or set(artifact_records) != expected_names:
            return "completed_run_artifact_manifest_mismatch"
        actual_names = {path.name for path in resolved_run.iterdir()}
        if actual_names != expected_names | {"manifest.json"}:
            return "completed_run_unmanifested_or_missing_artifacts"
        checked: dict[str, dict[str, Any]] = {}
        for name in sorted(expected_names):
            record = artifact_records[name]
            if (not isinstance(record, dict) or set(record) != {"bytes", "sha256"}
                    or not isinstance(record["bytes"], int)
                    or isinstance(record["bytes"], bool) or record["bytes"] < 0
                    or not isinstance(record["sha256"], str)
                    or not SHA256_RE.fullmatch(record["sha256"])):
                return "completed_run_artifact_record_invalid"
            artifact_path = _confined(
                resolved_run, resolved_run / name, "completed_run_artifact"
            )
            if (artifact_path.stat().st_size != record["bytes"]
                    or _sha256(artifact_path) != record["sha256"]):
                return "completed_run_artifact_hash_mismatch"
            checked[name] = record
        lock_path = resolved_run / "selection_locked_before_test.json"
        lock = _read_json(
            lock_path, "completed_run_selection_lock_invalid",
            max_bytes=MAX_COMPLETED_RUN_METADATA_BYTES,
        )
        report = _read_json(
            resolved_run / "report.json", "completed_run_report_invalid",
            max_bytes=MAX_COMPLETED_RUN_METADATA_BYTES,
        )
        if (lock.get("training_key") != training_key
                or lock.get("evaluation_generation_id")
                   != expected_payload["evaluation_generation_id"]
                or lock.get("holdout_cohort_sha256") != holdout_cohort_sha256
                or lock.get("policy_sha256") != expected_payload["policy"]["policy_sha256"]
                or manifest.get("selection_lock_sha256") != checked[
                    "selection_locked_before_test.json"]["sha256"]
                or report.get("training_key") != training_key
                or report.get("evaluation_generation_id")
                   != expected_payload["evaluation_generation_id"]
                or report.get("holdout_cohort_sha256") != holdout_cohort_sha256
                or report.get("policy_sha256") != expected_payload["policy"]["policy_sha256"]
                or report.get("predictor_columns") != list(PREDICTOR_COLUMNS)
                or report.get("deployment_status")
                   != expected_training.get("deployment_status")
                or report.get("operational_use_allowed")
                   is not expected_training.get("operational_use_allowed")):
            return "completed_run_selection_or_report_mismatch"
    except (OSError, ValueError, TypeError, KeyError, RuntimeError):
        return "completed_run_integrity_unverifiable"
    return None


def _existing_run_result(
    run_dir: Path, training_key: str, payload: dict[str, Any],
    *, holdout_cohort_sha256: str, current_input_rows: list[dict[str, str]],
    test_rows: list[dict[str, str]], source_lineage: dict[str, Any],
    writes_performed: bool = False,
) -> TrainingRunResult:
    import wildfire_holdout_registry

    reconciliation_writes = False
    blocker = _completed_run_blocker(
        run_dir, training_key, payload, holdout_cohort_sha256
    )
    if blocker is None:
        try:
            registry_status = wildfire_holdout_registry.check_test_cohort(
                HOLDOUT_REGISTRY_PATH,
                generation_id=payload["evaluation_generation_id"],
                training_key=training_key,
                policy_sha256=payload["policy"]["policy_sha256"],
                label_manifest_sha256=payload["inputs"]["label_manifest_sha256"],
                test_rows=test_rows,
                current_input_rows=current_input_rows,
                source_lineage=source_lineage,
                model_root=MODEL_ROOT,
            )
            if registry_status.get("status") != "already_completed":
                registry_blocker = registry_status.get("blocker")
                if registry_blocker == "reservation_exists_review_required":
                    completion = wildfire_holdout_registry.complete_reservation(
                        HOLDOUT_REGISTRY_PATH,
                        generation_id=payload["evaluation_generation_id"],
                        training_key=training_key,
                        manifest_path=run_dir / "manifest.json",
                        model_root=MODEL_ROOT,
                        include_write_status=True,
                    )
                    reconciliation_writes = (
                        completion.get("writes_performed") is True
                    )
                    if completion.get("status") == "complete":
                        return TrainingRunResult(
                            status="reservation_reconciled",
                            path=run_dir,
                            training_key=training_key,
                            writes_performed=reconciliation_writes,
                            trainer_invoked=False,
                        )
                    blocker = "holdout_registry_reconciliation_unverified"
                else:
                    blocker = registry_blocker or (
                        "holdout_registry_completion_not_verified"
                    )
        except (OSError, RuntimeError, ValueError, TypeError, KeyError) as error:
            blocker = f"holdout_registry_unverifiable:{type(error).__name__}"
    return TrainingRunResult(
        status="already_trained" if blocker is None else "review_required",
        path=run_dir,
        training_key=training_key,
        writes_performed=writes_performed or reconciliation_writes,
        blocker=blocker,
    )


def _run_trusted_verifier(
    bundle_dir: Path, policy: dict[str, Any], bundle_manifest_sha256: str,
    proof_artifact_hashes: dict[str, str], outcome_hashes: dict[str, str],
) -> dict[str, Any]:
    trusted = policy["trusted_settlement_verifier"]
    code_path = _confined(ROOT, ROOT / trusted["verifier_code_path"],
                          "trusted_settlement_verifier")
    try:
        process = subprocess.run(
            [sys.executable, str(code_path), "--verify-bundle", str(bundle_dir),
             "--offline", "--read-only"],
            cwd=ROOT, capture_output=True, text=True, timeout=300, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise VerificationRunError("trusted_verifier_execution_failed", None) from error
    try:
        result = json.loads(
            process.stdout,
            object_pairs_hook=_json_object_without_duplicate_keys,
        )
    except (TypeError, ValueError, RecursionError) as error:
        raise VerificationRunError("trusted_verifier_result_invalid", None) from error
    writes = result.get("writes_performed") if isinstance(result, dict) else None
    if not isinstance(result, dict) or process.returncode != 0:
        raise VerificationRunError("trusted_verifier_rejected_bundle",
                                   writes if isinstance(writes, bool) else None)
    if (not _is_schema_v1(result.get("schema_version"))
            or result.get("status") != "verified"
            or result.get("bundle_manifest_sha256") != bundle_manifest_sha256
            or result.get("proof_artifact_hashes") != proof_artifact_hashes
            or result.get("source_vintage_outcome_manifest_sha256") != outcome_hashes
            or result.get("writes_performed") is not False
            or result.get("provider_requests_performed") is not False):
        raise VerificationRunError("trusted_verifier_binding_or_side_effect_check_failed",
                                   writes if isinstance(writes, bool) else None)
    return result


def _key_index(frame: pd.DataFrame, field: str) -> pd.MultiIndex:
    for column in ("grid_id", "source_vintage_id"):
        if frame[column].isna().any() or not frame[column].map(
            lambda value: isinstance(value, str) and bool(value.strip())
        ).all():
            raise ValueError(f"{field}_{column}_invalid")
    frame["issue_time_utc"] = _utc_series(frame["issue_time_utc"], f"{field}_issue_time")
    if frame.duplicated(list(KEYS)).any():
        raise ValueError(f"{field}_duplicate_keys")
    return pd.MultiIndex.from_frame(frame.loc[:, list(KEYS)])


def _validate_candidate_frame(
    frame: pd.DataFrame, manifest: dict[str, Any], source_vintage_id: str,
    artifact: dict[str, Any],
) -> pd.DataFrame:
    required = (*PREDICTOR_COLUMNS, *KEYS, "target_start_utc",
                "target_end_exclusive_utc", "label_detection_any",
                "weather_available_at_utc", "archive_manifest_sha256",
                "gold_manifest_sha256")
    _require_columns(frame, required, "candidate")
    expected_issue = pd.Timestamp(manifest.get("issue_time_utc"))
    if expected_issue.tzinfo is None or expected_issue.utcoffset() != timedelta(0):
        raise ValueError("candidate_manifest_issue_time_invalid")
    if (manifest.get("status") != "candidate_only"
            or manifest.get("training_ready") is not False
            or not candidate_matches_contract(manifest)
            or manifest.get("source_vintage_id") != source_vintage_id
            or manifest.get("candidate_id") != source_vintage_id
            or manifest.get("row_count") != len(frame)
            or artifact.get("rows") != len(frame)):
        raise ValueError("candidate_manifest_contract_invalid")
    if frame[list(PREDICTOR_COLUMNS)].isna().any().any():
        raise ValueError("candidate_predictor_missing")
    for column in PREDICTOR_COLUMNS:
        if str(frame[column].dtype) != "float32":
            raise ValueError(f"candidate_predictor_dtype_invalid:{column}")
        values = frame[column].to_numpy(dtype=np.float64)
        if not np.isfinite(values).all():
            raise ValueError(f"candidate_predictor_nonfinite:{column}")
    if frame["label_detection_any"].notna().any():
        raise ValueError("candidate_contains_preassigned_label")
    index = _key_index(frame, "candidate")
    frame["target_start_utc"] = _utc_series(frame["target_start_utc"], "candidate_target_start")
    frame["target_end_exclusive_utc"] = _utc_series(
        frame["target_end_exclusive_utc"], "candidate_target_end"
    )
    frame["weather_available_at_utc"] = _utc_series(
        frame["weather_available_at_utc"], "candidate_weather_available_at"
    )
    issue = frame["issue_time_utc"]
    if (not frame["source_vintage_id"].eq(source_vintage_id).all()
            or not issue.eq(expected_issue.tz_convert("UTC")).all()
            or not frame["target_start_utc"].eq(issue).all()
            or not frame["target_end_exclusive_utc"].eq(
                issue + pd.Timedelta(24, unit="h")
            ).all()
            or not frame["weather_available_at_utc"].le(issue).all()):
        raise ValueError("candidate_window_or_vintage_mismatch")
    source = manifest.get("source_archive")
    gold = manifest.get("gold_reference")
    if (not isinstance(source, dict) or not isinstance(gold, dict)
            or not isinstance(source.get("archive_manifest_sha256"), str)
            or not isinstance(gold.get("gold_manifest_sha256"), str)
            or not frame["archive_manifest_sha256"].eq(
                source["archive_manifest_sha256"]
            ).all()
            or not frame["gold_manifest_sha256"].eq(
                gold["gold_manifest_sha256"]
            ).all()):
        raise ValueError("candidate_source_lineage_mismatch")
    if len(index) == 0:
        raise ValueError("candidate_has_no_rows")
    return frame


def _load_candidate(
    source_vintage_id: str, candidate_root: Path,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    source_vintage_id = _safe_id(source_vintage_id, "source_vintage_id")
    candidate_dir = _confined(
        candidate_root, candidate_root / source_vintage_id,
        "candidate_directory", must_exist=False,
    )
    if not candidate_dir.is_dir():
        raise FileNotFoundError("candidate_directory_missing")
    manifest_path = _confined(candidate_dir, candidate_dir / "manifest.json", "candidate_manifest")
    manifest = _read_json(manifest_path, "candidate_manifest_invalid")
    candidate_path, artifact = _manifest_artifact(
        manifest, "candidate.parquet", candidate_dir, "candidate_artifact"
    )
    frame = pd.read_parquet(candidate_path)
    frame = _validate_candidate_frame(frame, manifest, source_vintage_id, artifact)
    import wildfire_operational_pipeline as pipeline

    cycle = pipeline.inspect_cycle(source_vintage_id)
    if (cycle.get("source_archive_integrity_verified") is not True
            or cycle.get("candidate_integrity_verified") is not True):
        raise ValueError("candidate_source_archive_integrity_failed")
    source_record = manifest["source_archive"]
    return frame, {
        "candidate_manifest_path": manifest_path,
        "candidate_manifest_sha256": _sha256(manifest_path),
        "candidate_artifact_path": candidate_path,
        "candidate_artifact_sha256": artifact["sha256"],
        "candidate_manifest": manifest,
        "cycle": cycle,
        "source_archive_manifest_sha256": source_record["archive_manifest_sha256"],
    }


def _validate_proof_manifest(
    proof: dict[str, Any], policy: dict[str, Any], label_vintage_id: str,
    expected_outcomes: dict[str, str], maturity_sha256: str,
    opportunity_sha256: str, positive_sha256: str,
) -> None:
    trusted = policy["trusted_settlement_verifier"]
    viirs_policy = policy["viirs_qa_provenance"]
    if (not _is_schema_v1(proof.get("schema_version"))
            or proof.get("proof_type") != "settled_label_maturity"
            or proof.get("status") != "verified"
            or proof.get("provider_maturity_verified") is not True
            or proof.get("label_vintage_id") != label_vintage_id
            or proof.get("verifier_id") != trusted["verifier_id"]
            or proof.get("verifier_code_path") != trusted["verifier_code_path"]
            or proof.get("verifier_code_sha256") != trusted["verifier_code_sha256"]
            or proof.get("maturity_proofs_sha256") != maturity_sha256
            or proof.get("opportunity_proof_sha256") != opportunity_sha256
            or proof.get("positive_proof_sha256") != positive_sha256
            or proof.get("qa_policy_path") != viirs_policy["qa_policy_path"]
            or proof.get("qa_policy_id") != viirs_policy["qa_policy_id"]
            or proof.get("qa_policy_sha256") != viirs_policy["qa_policy_sha256"]
            or proof.get("product_guide_path") != viirs_policy["product_guide_path"]
            or proof.get("product_guide_sha256") != viirs_policy["product_guide_sha256"]):
        raise ValueError("maturity_proof_manifest_invalid")
    product_pairs = proof.get("product_pairs")
    allowed_pairs = {
        (item["fire_product_short_name"], item["fire_product_version"],
         item["geolocation_product_short_name"], item["geolocation_product_version"])
        for item in viirs_policy["allowed_product_pairs"]
    }
    observed_pairs: set[tuple[str, str, str, str, str]] = set()
    source_pair_vintages: set[str] = set()
    if not isinstance(product_pairs, list) or not product_pairs:
        raise ValueError("maturity_proof_product_pairs_missing")
    for pair in product_pairs:
        if not isinstance(pair, dict):
            raise ValueError("maturity_proof_product_pair_invalid")
        source_vintage_id = pair.get("source_vintage_id")
        if not isinstance(source_vintage_id, str) or source_vintage_id not in expected_outcomes:
            raise ValueError("maturity_proof_product_pair_vintage_invalid")
        observed = (
            pair.get("fire_product_short_name"), pair.get("fire_product_version"),
            pair.get("geolocation_product_short_name"), pair.get("geolocation_product_version"),
        )
        source_pair = (source_vintage_id, *observed)
        if observed not in allowed_pairs or source_pair in observed_pairs:
            raise ValueError("maturity_proof_product_version_not_approved")
        observed_pairs.add(source_pair)
        source_pair_vintages.add(source_vintage_id)
    if source_pair_vintages != set(expected_outcomes):
        raise ValueError("maturity_proof_product_pair_vintage_coverage_mismatch")
    verified_at = pd.Timestamp(proof.get("verified_at_utc"))
    if verified_at.tzinfo is None or verified_at.utcoffset() != timedelta(0):
        raise ValueError("maturity_proof_verified_at_invalid")
    vintage_proofs = proof.get("source_vintages")
    if not isinstance(vintage_proofs, list):
        raise ValueError("maturity_proof_source_vintages_missing")
    observed = {}
    for item in vintage_proofs:
        if not isinstance(item, dict):
            raise ValueError("maturity_proof_source_vintage_invalid")
        vintage = item.get("source_vintage_id")
        outcome_hash = item.get("outcome_manifest_sha256")
        if (not isinstance(vintage, str) or vintage in observed
                or not isinstance(outcome_hash, str) or not SHA256_RE.fullmatch(outcome_hash)):
            raise ValueError("maturity_proof_source_vintage_invalid")
        observed[vintage] = outcome_hash
    if observed != expected_outcomes:
        raise ValueError("maturity_proof_outcome_lineage_mismatch")


def _validate_proof_rows(
    proofs: pd.DataFrame, required: tuple[str, ...], field: str,
) -> pd.DataFrame:
    _require_columns(proofs, required, field)
    proofs = proofs.copy()
    proof_index = _key_index(proofs, field)
    proofs["target_start_utc"] = _utc_series(proofs["target_start_utc"], f"{field}_target_start")
    proofs["target_end_exclusive_utc"] = _utc_series(
        proofs["target_end_exclusive_utc"], f"{field}_target_end"
    )
    if (not proofs["proof_id"].map(
            lambda value: isinstance(value, str) and bool(value.strip())
        ).all()
            or proofs["proof_id"].duplicated().any()):
        raise ValueError(f"{field}_proof_id_invalid")
    return proofs.set_index(list(KEYS))


def _validate_evidence_product_pairs(
    evidence: dict[str, Any], policy: dict[str, Any], source_vintage_id: str,
) -> None:
    viirs = policy["viirs_qa_provenance"]
    if (evidence.get("qa_policy_path") != viirs["qa_policy_path"]
            or evidence.get("qa_policy_id") != viirs["qa_policy_id"]
            or evidence.get("qa_policy_sha256") != viirs["qa_policy_sha256"]
            or evidence.get("product_guide_path") != viirs["product_guide_path"]
            or evidence.get("product_guide_sha256") != viirs["product_guide_sha256"]):
        raise ValueError("row_proof_qa_policy_or_guide_pin_mismatch")
    allowed = {
        (item["fire_product_short_name"], item["fire_product_version"],
         item["geolocation_product_short_name"], item["geolocation_product_version"])
        for item in viirs["allowed_product_pairs"]
    }
    pairs = evidence.get("product_pairs")
    if not isinstance(pairs, list) or not pairs:
        raise ValueError("row_proof_product_pairs_missing")
    seen = set()
    for pair in pairs:
        if not isinstance(pair, dict) or pair.get("source_vintage_id") != source_vintage_id:
            raise ValueError("row_proof_product_pair_vintage_mismatch")
        key = (
            pair.get("fire_product_short_name"), pair.get("fire_product_version"),
            pair.get("geolocation_product_short_name"), pair.get("geolocation_product_version"),
        )
        if key not in allowed or key in seen:
            raise ValueError("row_proof_product_version_not_approved")
        seen.add(key)


def _verify_proof_artifacts_for_row(
    row: pd.Series, proof_type: str, proof_bundle_root: Path, source_root: Path,
    policy: dict[str, Any], expected_outcome_sha256: str,
) -> dict[str, Any]:
    path_value = row.get("proof_artifact_path")
    digest = row.get("proof_artifact_sha256")
    evidence_path_value = row.get("evidence_artifact_path")
    evidence_digest = row.get("evidence_artifact_sha256")
    if (not isinstance(path_value, str) or not path_value
            or Path(path_value).is_absolute() or ".." in Path(path_value).parts
            or not isinstance(digest, str) or not SHA256_RE.fullmatch(digest)
            or not isinstance(evidence_path_value, str) or not evidence_path_value
            or Path(evidence_path_value).is_absolute()
            or ".." in Path(evidence_path_value).parts
            or not isinstance(evidence_digest, str)
            or not SHA256_RE.fullmatch(evidence_digest)):
        raise ValueError("row_proof_artifact_reference_invalid")
    proof_path = _confined(
        proof_bundle_root, proof_bundle_root / path_value, "row_proof_artifact"
    )
    if _sha256(proof_path) != digest:
        raise ValueError("row_proof_artifact_sha256_mismatch")
    evidence_path = _confined(
        source_root, source_root / evidence_path_value, "row_evidence_artifact"
    )
    if _sha256(evidence_path) != evidence_digest:
        raise ValueError("row_evidence_artifact_sha256_mismatch")
    evidence = _read_json(proof_path, "row_proof_artifact_schema_invalid")
    key = row.name
    if not isinstance(key, tuple) or len(key) != 3:
        raise ValueError("row_proof_key_invalid")
    target_start = pd.Timestamp(row["target_start_utc"]).tz_convert("UTC")
    target_end = pd.Timestamp(row["target_end_exclusive_utc"]).tz_convert("UTC")
    expected_key = {
        "grid_id": str(key[0]),
        "issue_time_utc": pd.Timestamp(key[1]).tz_convert("UTC").isoformat(),
        "source_vintage_id": str(key[2]),
    }
    expected_window = {
        "start_inclusive_utc": target_start.isoformat(),
        "end_exclusive_utc": target_end.isoformat(),
    }
    trusted = policy["trusted_settlement_verifier"]
    if (not _is_schema_v1(evidence.get("schema_version"))
            or evidence.get("status") != "verified"
            or evidence.get("proof_type") != proof_type
            or evidence.get("proof_id") != row["proof_id"]
            or evidence.get("key") != expected_key
            or evidence.get("target_window") != expected_window
            or evidence.get("verifier_id") != trusted["verifier_id"]
            or evidence.get("verifier_code_path") != trusted["verifier_code_path"]
            or evidence.get("verifier_code_sha256") != trusted["verifier_code_sha256"]
            or evidence.get("outcome_manifest_sha256") != expected_outcome_sha256
            or evidence.get("evidence_artifact") != {
                "path": evidence_path_value, "sha256": evidence_digest,
            }):
        raise ValueError("row_proof_artifact_schema_or_binding_invalid")
    _validate_evidence_product_pairs(evidence, policy, str(key[2]))
    source_artifacts = evidence.get("source_artifacts")
    if not isinstance(source_artifacts, list) or not source_artifacts:
        raise ValueError("row_proof_source_artifacts_missing")
    checked_hashes: set[str] = set()
    for artifact in source_artifacts:
        if not isinstance(artifact, dict):
            raise ValueError("row_proof_source_artifact_invalid")
        relative = artifact.get("path")
        sha = artifact.get("sha256")
        if (not isinstance(relative, str) or not relative
                or Path(relative).is_absolute() or ".." in Path(relative).parts
                or not isinstance(sha, str) or not SHA256_RE.fullmatch(sha)):
            raise ValueError("row_proof_source_artifact_reference_invalid")
        source_path = _confined(source_root, source_root / relative,
                                "row_proof_source_artifact")
        if _sha256(source_path) != sha:
            raise ValueError("row_proof_source_artifact_sha256_mismatch")
        if artifact.get("bytes") is not None and artifact["bytes"] != source_path.stat().st_size:
            raise ValueError("row_proof_source_artifact_byte_count_mismatch")
        checked_hashes.add(sha)
    if expected_outcome_sha256 not in checked_hashes or evidence_digest not in checked_hashes:
        raise ValueError("row_proof_sources_do_not_pin_outcome_and_evidence")
    return evidence


def validate_label_join(
    candidates: pd.DataFrame, labels: pd.DataFrame,
    maturity_proofs: pd.DataFrame, opportunity_proofs: pd.DataFrame,
    positive_proofs: pd.DataFrame,
    source_lineage: dict[str, dict[str, str]], label_vintage_id: str,
    maturity_proof_manifest_sha256: str,
    proof_bundle_root: Path, source_root: Path, policy: dict[str, Any],
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Validate exact candidate/label keys and return settled rows only."""
    candidates = candidates.copy()
    labels = labels.copy()
    _require_columns(labels, LABEL_COLUMNS, "settled_labels")
    candidate_index = _key_index(candidates, "candidate")
    label_index = _key_index(labels, "settled_labels")
    if len(candidate_index) != len(label_index) or set(candidate_index) != set(label_index):
        raise ValueError("candidate_label_key_coverage_mismatch")
    if labels["label_vintage_id"].isna().any() or not labels["label_vintage_id"].eq(
        label_vintage_id
    ).all():
        raise ValueError("label_vintage_id_mismatch")
    labels["target_start_utc"] = _utc_series(labels["target_start_utc"], "label_target_start")
    labels["target_end_exclusive_utc"] = _utc_series(
        labels["target_end_exclusive_utc"], "label_target_end"
    )
    labels["label_available_at_utc"] = _utc_series(
        labels["label_available_at_utc"], "label_available_at", nullable=True
    )
    candidate_by_key = candidates.set_index(list(KEYS))
    label_by_key = labels.set_index(list(KEYS))
    for key, label in label_by_key.iterrows():
        candidate = candidate_by_key.loc[key]
        vintage = str(key[2])
        lineage = source_lineage.get(vintage)
        if lineage is None:
            raise ValueError("label_source_vintage_unpinned")
        if (label["candidate_manifest_sha256"] != lineage["candidate_manifest_sha256"]
                or label["candidate_artifact_sha256"] != lineage["candidate_artifact_sha256"]
                or label["outcome_manifest_sha256"] != lineage["outcome_manifest_sha256"]):
            raise ValueError("label_row_lineage_hash_mismatch")
        if (label["target_start_utc"] != candidate["target_start_utc"]
                or label["target_end_exclusive_utc"] != candidate["target_end_exclusive_utc"]):
            raise ValueError("label_candidate_window_mismatch")
        if label["maturity_proof_manifest_sha256"] != maturity_proof_manifest_sha256:
            raise ValueError("label_maturity_proof_manifest_hash_mismatch")
        state = label["label_status"]
        if not isinstance(state, str) or state not in LABEL_STATES:
            raise ValueError("label_state_invalid")
        target = label["label_detection_any"]
        expected = LABEL_STATES[state]
        if expected is None:
            if not pd.isna(target):
                raise ValueError("unknown_label_has_binary_target")
            continue
        if (isinstance(target, (bool, np.bool_))
                or not isinstance(target, (int, float, np.integer, np.floating))
                or pd.isna(target) or float(target) != expected):
            raise ValueError("settled_label_state_target_mismatch")
        available_at = label["label_available_at_utc"]
        if pd.isna(available_at) or available_at < label["target_end_exclusive_utc"]:
            raise ValueError("settled_label_availability_precedes_window_end")
        if label["maturity_proof_manifest_sha256"] != maturity_proof_manifest_sha256:
            raise ValueError("settled_label_maturity_proof_hash_mismatch")

    maturity = _validate_proof_rows(maturity_proofs, MATURITY_COLUMNS, "maturity_proofs")
    opportunity = _validate_proof_rows(
        opportunity_proofs, OPPORTUNITY_COLUMNS, "opportunity_proofs"
    )
    positive = _validate_proof_rows(positive_proofs, POSITIVE_COLUMNS, "positive_proofs")
    maturity["label_available_at_utc"] = _utc_series(
        maturity["label_available_at_utc"], "maturity_proof_available_at"
    )
    expected_opportunity_keys = set(label_by_key.index[
        label_by_key["label_status"].eq("negative_settled")
    ])
    expected_positive_keys = set(label_by_key.index[
        label_by_key["label_status"].eq("positive_settled")
    ])
    expected_maturity_keys = expected_opportunity_keys | expected_positive_keys
    if set(maturity.index) != expected_maturity_keys:
        raise ValueError("maturity_proof_key_coverage_mismatch")
    if set(opportunity.index) != expected_opportunity_keys:
        raise ValueError("opportunity_proof_key_coverage_mismatch")
    if set(positive.index) != expected_positive_keys:
        raise ValueError("positive_proof_key_coverage_mismatch")
    for key, label in label_by_key.iterrows():
        state = label["label_status"]
        if state == "unknown":
            continue
        maturity_proof = maturity.loc[key]
        if (not isinstance(label["maturity_proof_id"], str)
                or not isinstance(label["maturity_proof_sha256"], str)
                or label["maturity_proof_id"] != maturity_proof["proof_id"]
                or label["maturity_proof_sha256"] != maturity_proof["proof_sha256"]
                or not isinstance(maturity_proof["provider_maturity_verified"],
                                  (bool, np.bool_))
                or not bool(maturity_proof["provider_maturity_verified"])
                or maturity_proof["outcome_manifest_sha256"]
                   != source_lineage[str(key[2])]["outcome_manifest_sha256"]
                or maturity_proof["target_start_utc"] != label["target_start_utc"]
                or maturity_proof["target_end_exclusive_utc"]
                   != label["target_end_exclusive_utc"]
                or maturity_proof["label_available_at_utc"]
                   != label["label_available_at_utc"]
                or not isinstance(maturity_proof["provider_maturity_evidence_sha256"], str)
                or not SHA256_RE.fullmatch(
                    maturity_proof["provider_maturity_evidence_sha256"]
                )
                or maturity_proof["provider_maturity_evidence_sha256"]
                   != maturity_proof["evidence_artifact_sha256"]
                or _canonical_proof_hash(maturity_proof, MATURITY_HASH_FIELDS)
                   != maturity_proof["proof_sha256"]):
            raise ValueError("settled_label_row_maturity_proof_invalid")
        maturity_evidence = _verify_proof_artifacts_for_row(
            maturity_proof, "provider_maturity", proof_bundle_root,
            source_root, policy, source_lineage[str(key[2])]["outcome_manifest_sha256"],
        )
        if (maturity_evidence.get("provider_maturity_verified") is not True
                or maturity_evidence.get("label_available_at_utc")
                   != label["label_available_at_utc"].isoformat()):
            raise ValueError("row_maturity_evidence_claim_mismatch")
        if state == "negative_settled":
            proof_id = label["opportunity_proof_id"]
            if not isinstance(proof_id, str) or key not in opportunity.index:
                raise ValueError("negative_label_per_cell_opportunity_proof_missing")
            proof = opportunity.loc[key]
            if (proof["proof_id"] != proof_id
                    or label["opportunity_proof_sha256"] != proof["proof_sha256"]
                    or not isinstance(proof["opportunity_complete"], (bool, np.bool_))
                    or not bool(proof["opportunity_complete"])
                    or not isinstance(proof["evidence_artifact_sha256"], str)
                    or not SHA256_RE.fullmatch(proof["evidence_artifact_sha256"])
                    or proof["outcome_manifest_sha256"]
                       != source_lineage[str(key[2])]["outcome_manifest_sha256"]
                    or proof["target_start_utc"] != label["target_start_utc"]
                    or proof["target_end_exclusive_utc"] != label["target_end_exclusive_utc"]
                    or _canonical_proof_hash(proof, OPPORTUNITY_HASH_FIELDS)
                       != proof["proof_sha256"]
                    or pd.notna(label["positive_proof_id"])
                    or pd.notna(label["positive_proof_sha256"])):
                raise ValueError("negative_label_per_cell_opportunity_proof_invalid")
            opportunity_evidence = _verify_proof_artifacts_for_row(
                proof, "per_cell_observation_opportunity", proof_bundle_root,
                source_root, policy, source_lineage[str(key[2])]["outcome_manifest_sha256"],
            )
            if opportunity_evidence.get("opportunity_complete") is not True:
                raise ValueError("row_opportunity_evidence_not_complete")
        if state == "positive_settled":
            proof_id = label["positive_proof_id"]
            if not isinstance(proof_id, str) or key not in positive.index:
                raise ValueError("positive_label_observation_proof_missing")
            proof = positive.loc[key]
            count = pd.to_numeric(pd.Series([proof["qualifying_observation_count"]]),
                                  errors="coerce").iloc[0]
            if (proof["proof_id"] != proof_id
                    or label["positive_proof_sha256"] != proof["proof_sha256"]
                    or not isinstance(proof["spatial_checks_verified"], (bool, np.bool_))
                    or not bool(proof["spatial_checks_verified"])
                    or pd.isna(count) or not math.isfinite(float(count))
                    or not float(count).is_integer() or int(count) <= 0
                    or not isinstance(proof["evidence_artifact_sha256"], str)
                    or not SHA256_RE.fullmatch(proof["evidence_artifact_sha256"])
                    or proof["outcome_manifest_sha256"]
                       != source_lineage[str(key[2])]["outcome_manifest_sha256"]
                    or proof["target_start_utc"] != label["target_start_utc"]
                    or proof["target_end_exclusive_utc"] != label["target_end_exclusive_utc"]
                    or _canonical_proof_hash(proof, POSITIVE_HASH_FIELDS)
                       != proof["proof_sha256"]
                    or pd.notna(label["opportunity_proof_id"])
                    or pd.notna(label["opportunity_proof_sha256"])):
                raise ValueError("positive_label_observation_proof_invalid")
            positive_evidence = _verify_proof_artifacts_for_row(
                proof, "positive_observation", proof_bundle_root,
                source_root, policy, source_lineage[str(key[2])]["outcome_manifest_sha256"],
            )
            if (positive_evidence.get("spatial_checks_verified") is not True
                    or positive_evidence.get("qualifying_observation_count") != int(count)):
                raise ValueError("row_positive_evidence_claim_mismatch")

    joined = candidates.drop(
        columns=["label_detection_any", "label_status"], errors="ignore"
    ).set_index(list(KEYS)).join(
        label_by_key[["label_detection_any", "label_status", "label_available_at_utc"]],
        how="inner",
        validate="one_to_one",
    ).reset_index()
    unknown_rows = int(joined["label_status"].eq("unknown").sum())
    settled = joined.loc[joined["label_status"].isin(
        ["positive_settled", "negative_settled"]
    )].copy()
    settled["target"] = settled["label_detection_any"].astype("int8")
    if settled.empty:
        raise ValueError("no_settled_label_rows")
    return settled.reset_index(drop=True), {
        "candidate_rows": int(len(candidates)),
        "settled_rows": int(len(settled)),
        "positive_rows": int(settled["target"].sum()),
        "negative_rows": int((settled["target"] == 0).sum()),
        "unknown_rows_excluded": unknown_rows,
    }


def _outcome_path_and_hash(
    source_vintage_id: str, snapshot_id: str,
) -> tuple[Path, str, dict[str, Any], str]:
    outcome_dir = OUTCOME_ROOT / source_vintage_id / snapshot_id
    manifest_path = _confined(
        OUTCOME_ROOT, outcome_dir / "manifest.json", "outcome_manifest"
    )
    manifest = _read_json(manifest_path, "outcome_manifest_invalid")
    manifest_hash = _sha256(manifest_path)
    source = manifest.get("source_forecast_vintage")
    if (manifest.get("status") != "complete"
            or manifest.get("labels_assigned") is not False
            or manifest.get("training_ready") is not False
            or manifest.get("snapshot_id") != snapshot_id
            or not isinstance(source, dict)
            or source.get("archive_id") != source_vintage_id):
        raise ValueError("outcome_manifest_lineage_invalid")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise ValueError("outcome_artifact_manifest_missing")
    verified_artifacts: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for item in artifacts:
        if not isinstance(item, dict):
            raise ValueError("outcome_artifact_record_invalid")
        relative_value = item.get("path")
        digest = item.get("sha256")
        size = item.get("bytes")
        role = item.get("role") or "unspecified"
        if (not isinstance(relative_value, str) or not relative_value
                or not isinstance(digest, str) or not SHA256_RE.fullmatch(digest)
                or not isinstance(size, int) or isinstance(size, bool) or size < 0
                or not isinstance(role, str)):
            raise ValueError("outcome_artifact_record_invalid")
        relative = Path(relative_value)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("outcome_artifact_path_invalid")
        normalized_relative = relative.as_posix()
        if normalized_relative in seen_paths:
            raise ValueError("outcome_artifact_path_duplicate")
        seen_paths.add(normalized_relative)
        artifact_path = _confined(ROOT, ROOT / relative, "outcome_artifact")
        if (not artifact_path.is_file() or artifact_path.stat().st_size != size
                or _sha256(artifact_path) != digest):
            raise ValueError("outcome_artifact_integrity_failed")
        verified_artifacts.append({
            "path": normalized_relative,
            "sha256": digest,
            "bytes": size,
            "role": role,
        })
    import wildfire_holdout_registry

    artifact_set_sha256 = wildfire_holdout_registry.outcome_artifact_set_sha256(
        verified_artifacts
    )
    return manifest_path, manifest_hash, manifest, artifact_set_sha256


def _load_label_bundle(
    label_bundle_dir: Path, candidate_root: Path, policy: dict[str, Any],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    bundle_dir = _confined(LABEL_BUNDLE_ROOT, label_bundle_dir, "label_bundle_directory")
    manifest_path = _confined(bundle_dir, bundle_dir / "manifest.json", "label_bundle_manifest")
    manifest = _read_json(
        manifest_path, "settled_label_manifest_invalid",
        max_bytes=MAX_LABEL_MANIFEST_BYTES,
    )
    if (not _is_schema_v1(manifest.get("schema_version"))
            or manifest.get("status") != "complete"
            or manifest.get("labels_assigned") is not True
            or manifest.get("training_ready") is not True
            or manifest.get("bundle_id") != bundle_dir.name
            or manifest.get("feature_contract_id") != FEATURE_CONTRACT_ID
            or manifest.get("feature_contract_sha256") != FEATURE_CONTRACT_SHA256
            or manifest.get("label_contract_id") != LABEL_CONTRACT_ID
            or manifest.get("label_contract_sha256") != LABEL_CONTRACT_SHA256):
        raise ValueError("settled_label_manifest_contract_invalid")
    _explicit_utc(manifest.get("created_at_utc"), "settled_label_created_at_utc")
    label_vintage_id = _safe_id(manifest.get("label_vintage_id"), "label_vintage_id")
    source_records = manifest.get("source_vintages")
    if not isinstance(source_records, list) or not source_records:
        raise ValueError("settled_label_source_vintages_missing")
    candidate_frames: list[pd.DataFrame] = []
    source_lineage: dict[str, dict[str, str]] = {}
    expected_outcomes: dict[str, str] = {}
    for record in source_records:
        if not isinstance(record, dict):
            raise ValueError("settled_label_source_vintage_invalid")
        vintage = _safe_id(record.get("source_vintage_id"), "source_vintage_id")
        if vintage in source_lineage:
            raise ValueError("settled_label_duplicate_source_vintage")
        frame, candidate = _load_candidate(vintage, candidate_root)
        manifest_hash = candidate["candidate_manifest_sha256"]
        artifact_hash = candidate["candidate_artifact_sha256"]
        outcome_id = _safe_id(record.get("outcome_snapshot_id"), "outcome_snapshot_id")
        (outcome_path, outcome_hash, outcome_manifest,
         outcome_artifact_set_hash) = _outcome_path_and_hash(vintage, outcome_id)
        cycle_outcomes = candidate["cycle"].get("outcome_snapshots", [])
        if not any(isinstance(item, dict)
                   and item.get("snapshot_id") == outcome_id
                   and item.get("integrity_verified") is True for item in cycle_outcomes):
            raise ValueError("settled_label_outcome_integrity_failed")
        source_archive_hash = candidate["source_archive_manifest_sha256"]
        if (record.get("candidate_manifest_sha256") != manifest_hash
                or record.get("candidate_artifact_sha256") != artifact_hash
                or record.get("outcome_manifest_sha256") != outcome_hash
                or outcome_manifest.get("source_forecast_vintage", {}).get(
                    "manifest_sha256") != source_archive_hash):
            raise ValueError("settled_label_vintage_lineage_mismatch")
        source_lineage[vintage] = {
            "candidate_manifest_sha256": manifest_hash,
            "candidate_artifact_sha256": artifact_hash,
            "outcome_manifest_sha256": outcome_hash,
            "outcome_artifact_set_sha256": outcome_artifact_set_hash,
        }
        expected_outcomes[vintage] = outcome_hash
        candidate_frames.append(frame)

    all_candidates = pd.concat(candidate_frames, ignore_index=True)
    proof_path, proof_artifact = _manifest_artifact(
        manifest, PROOF_MANIFEST_NAME, bundle_dir, "maturity_proof_manifest"
    )
    maturity_path, maturity_artifact = _manifest_artifact(
        manifest, MATURITY_ARTIFACT_NAME, bundle_dir, "maturity_proofs"
    )
    opportunity_path, opportunity_artifact = _manifest_artifact(
        manifest, OPPORTUNITY_ARTIFACT_NAME, bundle_dir, "opportunity_proofs"
    )
    positive_path, positive_artifact = _manifest_artifact(
        manifest, POSITIVE_ARTIFACT_NAME, bundle_dir, "positive_proofs"
    )
    label_path, label_artifact = _manifest_artifact(
        manifest, LABEL_ARTIFACT_NAME, bundle_dir, "settled_labels"
    )
    bundle_manifest_sha256 = _sha256(manifest_path)
    proof_artifact_hashes = {
        LABEL_ARTIFACT_NAME: label_artifact["sha256"],
        PROOF_MANIFEST_NAME: proof_artifact["sha256"],
        MATURITY_ARTIFACT_NAME: maturity_artifact["sha256"],
        OPPORTUNITY_ARTIFACT_NAME: opportunity_artifact["sha256"],
        POSITIVE_ARTIFACT_NAME: positive_artifact["sha256"],
    }
    verifier_result = _run_trusted_verifier(
        bundle_dir, policy, bundle_manifest_sha256, proof_artifact_hashes,
        expected_outcomes,
    )
    proof_manifest = _read_json(proof_path, "maturity_proof_manifest_invalid")
    proof_sha = proof_artifact["sha256"]
    _validate_proof_manifest(
        proof_manifest, policy, label_vintage_id, expected_outcomes,
        maturity_artifact["sha256"], opportunity_artifact["sha256"],
        positive_artifact["sha256"],
    )
    labels = pd.read_parquet(label_path)
    if label_artifact.get("rows") != len(labels):
        raise ValueError("settled_label_row_count_mismatch")
    opportunity = pd.read_parquet(opportunity_path)
    positive = pd.read_parquet(positive_path)
    maturity = pd.read_parquet(maturity_path)
    if (maturity_artifact.get("rows") != len(maturity)
            or opportunity_artifact.get("rows") != len(opportunity)
            or positive_artifact.get("rows") != len(positive)):
        raise ValueError("label_proof_row_count_mismatch")
    joined, counts = validate_label_join(
        all_candidates, labels, maturity, opportunity, positive, source_lineage,
        label_vintage_id, proof_sha, bundle_dir, ROOT, policy,
    )
    return joined, {
        "label_bundle_id": manifest.get("bundle_id"),
        "label_vintage_id": label_vintage_id,
        "label_bundle_dir": bundle_dir,
        "label_manifest_sha256": bundle_manifest_sha256,
        "label_artifact_sha256": label_artifact["sha256"],
        "maturity_proof_manifest_sha256": proof_sha,
        "maturity_proofs_sha256": maturity_artifact["sha256"],
        "opportunity_proof_sha256": opportunity_artifact["sha256"],
        "positive_proof_sha256": positive_artifact["sha256"],
        "trusted_verifier_result_sha256": hashlib.sha256(
            json.dumps(verifier_result, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest(),
        "source_lineage": source_lineage,
        "counts": counts,
    }


def assign_chronological_splits(
    data: pd.DataFrame, policy: dict[str, Any],
) -> tuple[dict[str, np.ndarray], dict[str, Any]]:
    """Split whole UTC issue groups and purge windows crossing split boundaries."""
    split = policy["split"]
    data = data.copy()
    data["issue_time_utc"] = _utc_series(data["issue_time_utc"], "split_issue_time")
    data["target_start_utc"] = _utc_series(data["target_start_utc"], "split_target_start")
    data["target_end_exclusive_utc"] = _utc_series(
        data["target_end_exclusive_utc"], "split_target_end"
    )
    data["label_available_at_utc"] = _utc_series(
        data["label_available_at_utc"], "split_label_available_at"
    )
    order = split["partition_order"]
    group_times = pd.DatetimeIndex(data["issue_time_utc"].drop_duplicates().sort_values())
    if data.groupby("source_vintage_id", dropna=False)["issue_time_utc"].nunique().gt(1).any():
        raise ValueError("source_vintage_spans_multiple_issue_times")
    if (not data["target_start_utc"].eq(data["issue_time_utc"]).all()
            or not data["target_end_exclusive_utc"].eq(
                data["issue_time_utc"] + pd.Timedelta(24, unit="h")
            ).all()):
        raise ValueError("split_target_window_contract_invalid")
    cutoff_values = split["cutoffs_utc"]
    calibration_start = _explicit_utc(cutoff_values["calibration_start_utc"],
                                      "calibration_start_utc")
    validation_start = _explicit_utc(cutoff_values["validation_start_utc"],
                                     "validation_start_utc")
    test_start = _explicit_utc(cutoff_values["test_start_utc"], "test_start_utc")
    if not calibration_start < validation_start < test_start:
        raise ValueError("evaluation_policy_cutoffs_not_increasing")
    n_groups = len(group_times)
    base_positions: dict[str, pd.DatetimeIndex] = {
        "train": group_times[group_times < calibration_start],
        "calibration": group_times[(group_times >= calibration_start)
                                   & (group_times < validation_start)],
        "validation": group_times[(group_times >= validation_start)
                                  & (group_times < test_start)],
        "test": group_times[group_times >= test_start],
    }
    if set(np.concatenate([value.to_numpy() for value in base_positions.values()])) != set(
        group_times.to_numpy()
    ):
        raise ValueError("chronological_split_cutoff_coverage_mismatch")
    if any(len(base_positions[name]) == 0 for name in order):
        raise ValueError("chronological_split_group_support_failed")
    end_by_issue = data.groupby("issue_time_utc")["target_end_exclusive_utc"].max()
    boundary_pairs = [
        ("train_to_calibration", calibration_start),
        ("calibration_to_validation", validation_start),
        ("validation_to_test", test_start),
    ]
    purged_by_boundary: dict[str, list[str]] = {}
    purged_times: set[pd.Timestamp] = set()
    for boundary_name, boundary in boundary_pairs:
        crossing = [issue for issue in group_times
                    if issue < boundary and end_by_issue.loc[issue] > boundary]
        if crossing:
            purged_by_boundary[boundary_name] = [issue.isoformat() for issue in crossing]
            purged_times.update(crossing)
    availability_cutoffs = {
        "train": calibration_start,
        "calibration": validation_start,
        "validation": test_start,
    }
    late_groups_by_partition: dict[str, list[str]] = {}
    late_purged_times: set[pd.Timestamp] = set()
    for partition, availability_cutoff in availability_cutoffs.items():
        for issue in base_positions[partition]:
            if issue in purged_times:
                continue
            group = data.loc[data["issue_time_utc"].eq(issue)]
            if group["label_available_at_utc"].gt(availability_cutoff).any():
                late_groups_by_partition.setdefault(partition, []).append(issue.isoformat())
                late_purged_times.add(issue)
    purged_times.update(late_purged_times)
    positions = {
        name: pd.DatetimeIndex([issue for issue in base_positions[name]
                                if issue not in purged_times])
        for name in order
    }
    min_groups = split.get("minimum_groups_per_partition")
    if (not isinstance(min_groups, int) or isinstance(min_groups, bool)
            or any(len(positions[name]) < min_groups for name in order)):
        raise ValueError("chronological_split_group_support_failed_after_purge")
    masks = {
        name: data["issue_time_utc"].isin(positions[name]).to_numpy(dtype=bool)
        for name in order
    }
    partition_rows: dict[str, Any] = {}
    for name in order:
        subset = data.loc[masks[name]]
        if subset.empty:
            raise ValueError(f"chronological_split_empty:{name}")
        positive = int(subset["target"].sum())
        negative = int((subset["target"] == 0).sum())
        class_support: dict[str, Any] = {}
        for target, class_name in ((1, "positive"), (0, "negative")):
            class_rows = subset.loc[subset["target"].eq(target)]
            counts = {
                "rows": int(len(class_rows)),
                "issue_groups": int(class_rows["issue_time_utc"].nunique()),
                "issue_dates": int(class_rows["issue_time_utc"].dt.floor("D").nunique()),
                "iso_weeks": int(class_rows["issue_time_utc"].dt.strftime("%G-%V").nunique()),
            }
            minimums = {
                "rows": policy["class_support"][f"minimum_{class_name}_rows_per_partition"],
                "issue_groups": policy["class_support"][
                    f"minimum_{class_name}_issue_groups_per_partition"
                ],
                "issue_dates": policy["class_support"][
                    f"minimum_{class_name}_issue_dates_per_partition"
                ],
                "iso_weeks": policy["class_support"][
                    f"minimum_{class_name}_iso_weeks_per_partition"
                ],
            }
            if any(counts[key] < minimums[key] for key in counts):
                raise ValueError(
                    f"chronological_split_{class_name}_support_failed:{name}"
                )
            class_support[class_name] = counts
        partition_rows[name] = {
            "rows": int(len(subset)), "positive_rows": positive,
            "negative_rows": negative,
            "issue_groups": int(subset["issue_time_utc"].nunique()),
            "class_support": class_support,
            "first_issue_time_utc": subset["issue_time_utc"].min().isoformat(),
            "last_issue_time_utc": subset["issue_time_utc"].max().isoformat(),
        }
    if (policy["class_support"].get("training_negatives_must_be_at_least_training_positives") is True
            and partition_rows["train"]["negative_rows"] < partition_rows["train"]["positive_rows"]):
        raise ValueError("training_negative_support_below_positive_support")
    for left_name, right_name in zip(order, order[1:]):
        left = data.loc[masks[left_name]]
        right = data.loc[masks[right_name]]
        if left["target_end_exclusive_utc"].max() > right["issue_time_utc"].min():
            raise ValueError(f"chronological_split_target_windows_overlap:{left_name}:{right_name}")
    included_positions = set(np.flatnonzero(np.logical_or.reduce(list(masks.values()))))
    purged_positions = set(np.flatnonzero(~np.logical_or.reduce(list(masks.values()))))
    actual_purged_times = set(data.loc[list(purged_positions), "issue_time_utc"])
    if (included_positions | purged_positions != set(range(len(data)))
            or actual_purged_times != purged_times):
        raise ValueError("chronological_split_row_coverage_mismatch")
    purged_rows = int(len(purged_positions))
    return masks, {
        "policy_id": policy["policy_id"],
        "issue_groups": n_groups,
        "cutoffs_utc": {
            "calibration_start_utc": calibration_start.isoformat(),
            "validation_start_utc": validation_start.isoformat(),
            "test_start_utc": test_start.isoformat(),
        },
        "partitions": partition_rows,
        "row_count": int(len(data)),
        "purged_issue_groups_by_boundary": purged_by_boundary,
        "purged_issue_group_count": int(len(purged_times)),
        "purged_rows": purged_rows,
        "late_maturity_issue_groups_by_partition": late_groups_by_partition,
        "late_maturity_issue_group_count": int(len(late_purged_times)),
        "late_maturity_rows_purged": int(data["issue_time_utc"].isin(
            late_purged_times
        ).sum()),
        "unknown_rows_excluded_before_split": True,
    }


def discover_latest_label_bundle(
    bundle_root: Path | str | None = None,
) -> dict[str, Any]:
    """Find the newest complete, identity-pinned bundle without writing files.

    The result is only a deterministic selector. ``create_plan`` still verifies
    every label, proof, source artifact, policy pin, split, and holdout guard
    before an execute path can call ``train``.
    """
    raw_root = Path(bundle_root) if bundle_root is not None else LABEL_BUNDLE_ROOT
    common = {
        "writes_performed": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
    }
    if raw_root.is_symlink():
        return {**common, "status": "review_required",
                "blocker": "label_bundle_root_symlink_rejected"}
    if not raw_root.exists():
        return {**common, "status": "not_found",
                "blocker": "settled_label_bundle_root_missing",
                "bundle_count": 0}
    try:
        root = raw_root.resolve(strict=True)
        if not root.is_dir():
            raise ValueError("label_bundle_root_not_directory")
        entries = sorted(root.iterdir(), key=lambda path: path.name)
    except (OSError, RuntimeError, ValueError) as error:
        return {**common, "status": "review_required",
                "blocker": f"label_bundle_root_unavailable:{type(error).__name__}"}
    if len(entries) > MAX_LABEL_BUNDLE_SCAN:
        return {**common, "status": "review_required",
                "blocker": "label_bundle_scan_limit_reached",
                "entries_scanned": len(entries),
                "entry_limit": MAX_LABEL_BUNDLE_SCAN}

    candidates: list[tuple[pd.Timestamp, Path, str]] = []
    for entry in entries:
        if entry.is_symlink():
            return {**common, "status": "review_required",
                    "blocker": "label_bundle_entry_symlink_rejected",
                    "entry": entry.name}
        if not entry.is_dir():
            continue
        manifest_path = entry / "manifest.json"
        if not manifest_path.exists():
            continue
        if manifest_path.is_symlink() or not manifest_path.is_file():
            return {**common, "status": "review_required",
                    "blocker": "label_bundle_manifest_path_invalid",
                    "bundle_id": entry.name}
        try:
            if manifest_path.stat().st_size > MAX_LABEL_MANIFEST_BYTES:
                raise ValueError("label_bundle_manifest_oversize")
            with manifest_path.open("rb") as stream:
                manifest_bytes = stream.read(MAX_LABEL_MANIFEST_BYTES + 1)
            if len(manifest_bytes) > MAX_LABEL_MANIFEST_BYTES:
                raise ValueError("label_bundle_manifest_oversize")
            manifest = json.loads(
                manifest_bytes.decode("utf-8"),
                object_pairs_hook=_json_object_without_duplicate_keys,
            )
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError,
                RecursionError) as error:
            return {**common, "status": "review_required",
                    "blocker": f"label_bundle_manifest_unreadable:{type(error).__name__}",
                    "bundle_id": entry.name}
        if not isinstance(manifest, dict):
            return {**common, "status": "review_required",
                    "blocker": "label_bundle_manifest_invalid",
                    "bundle_id": entry.name}
        if (manifest.get("status") != "complete"
                or manifest.get("labels_assigned") is not True
                or manifest.get("training_ready") is not True):
            continue
        if (not _is_schema_v1(manifest.get("schema_version"))
                or manifest.get("bundle_id") != entry.name
                or manifest.get("feature_contract_id") != FEATURE_CONTRACT_ID
                or manifest.get("feature_contract_sha256") != FEATURE_CONTRACT_SHA256
                or manifest.get("label_contract_id") != LABEL_CONTRACT_ID
                or manifest.get("label_contract_sha256") != LABEL_CONTRACT_SHA256):
            return {**common, "status": "review_required",
                    "blocker": "complete_label_bundle_identity_invalid",
                    "bundle_id": entry.name}
        try:
            created_at = _explicit_utc(
                manifest.get("created_at_utc"), "label_bundle_created_at_utc"
            )
        except ValueError as error:
            return {**common, "status": "review_required",
                    "blocker": str(error), "bundle_id": entry.name}
        resolved_entry = entry.resolve(strict=True)
        if not resolved_entry.is_relative_to(root) or resolved_entry == root:
            return {**common, "status": "review_required",
                    "blocker": "label_bundle_path_outside_root",
                    "bundle_id": entry.name}
        candidates.append((
            created_at, resolved_entry, hashlib.sha256(manifest_bytes).hexdigest()
        ))

    if not candidates:
        return {**common, "status": "not_found",
                "blocker": "no_complete_settled_label_bundle",
                "bundle_count": 0, "entries_scanned": len(entries)}
    candidates.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    newest_time = candidates[0][0]
    newest = [item for item in candidates if item[0] == newest_time]
    if len(newest) != 1:
        return {**common, "status": "review_required",
                "blocker": "latest_label_bundle_timestamp_ambiguous",
                "bundle_ids": sorted(item[1].name for item in newest)}
    created_at, bundle_dir, manifest_sha = newest[0]
    return {
        **common,
        "status": "found",
        "bundle_id": bundle_dir.name,
        "bundle_path": str(bundle_dir),
        "created_at_utc": created_at.isoformat().replace("+00:00", "Z"),
        "manifest_sha256": manifest_sha,
        "bundle_count": len(candidates),
        "entries_scanned": len(entries),
    }


def create_plan(
    label_bundle_dir: Path | str,
    candidate_root: Path = CANDIDATE_ROOT,
    policy_path: Path = POLICY_PATH,
) -> dict[str, Any]:
    """Read-only preflight; validates bundle, split, and holdout registry."""
    try:
        policy, policy_sha = _load_policy(policy_path)
        data, inputs = _load_label_bundle(Path(label_bundle_dir), candidate_root, policy)
        masks, split_report = assign_chronological_splits(data, policy)
        worker_count = max(1, min(8, os.cpu_count() or 1))
        key_payload = _training_key_payload(
            inputs, policy, policy_sha,
            int(policy["training"]["random_seed"]), worker_count,
        )
        training_key = _training_key(key_payload)
        current_rows, test_rows, cohort_sha = _holdout_identity(data, masks, inputs)
        import wildfire_holdout_registry

        registry_status = wildfire_holdout_registry.check_test_cohort(
            HOLDOUT_REGISTRY_PATH,
            generation_id=key_payload["evaluation_generation_id"],
            training_key=training_key,
            policy_sha256=policy_sha,
            label_manifest_sha256=inputs["label_manifest_sha256"],
            test_rows=test_rows,
            current_input_rows=current_rows,
            source_lineage=inputs["source_lineage"],
            model_root=MODEL_ROOT if MODEL_ROOT.exists() else None,
        )
        if registry_status["status"] == "review_required":
            if registry_status.get("blocker") == "reservation_exists_review_required":
                run_dir = MODEL_ROOT / f"operational_wildfire_{training_key}"
                completed_run_blocker = _completed_run_blocker(
                    run_dir, training_key, key_payload, cohort_sha
                )
                if completed_run_blocker is None:
                    return {
                        "status": "reconciliation_available",
                        "training_ready": False,
                        "reconciliation_required": True,
                        "trainer_invoked": False,
                        "writes_performed": False,
                        "provider_requests_performed": False,
                        "training_key": training_key,
                        "evaluation_generation_id": key_payload[
                            "evaluation_generation_id"
                        ],
                        "holdout_cohort_sha256": cohort_sha,
                        "holdout_registry": registry_status,
                        "blocker": "holdout_completion_reconciliation_required",
                    }
            return {
                "status": "blocked",
                "training_ready": False,
                "reconciliation_required": False,
                "trainer_invoked": False,
                "writes_performed": False,
                "provider_requests_performed": False,
                "training_key": training_key,
                "evaluation_generation_id": key_payload["evaluation_generation_id"],
                "holdout_cohort_sha256": cohort_sha,
                "holdout_registry": registry_status,
                "blocker": registry_status.get("blocker", "holdout_registry_review_required"),
            }
        if registry_status["status"] == "already_completed":
            run_dir = MODEL_ROOT / f"operational_wildfire_{training_key}"
            blocker = _completed_run_blocker(
                run_dir, training_key, key_payload, cohort_sha
            )
            if blocker is not None:
                return {
                    "status": "blocked",
                    "training_ready": False,
                    "trainer_invoked": False,
                    "writes_performed": False,
                    "provider_requests_performed": False,
                    "training_key": training_key,
                    "evaluation_generation_id": key_payload[
                        "evaluation_generation_id"
                    ],
                    "holdout_cohort_sha256": cohort_sha,
                    "holdout_registry": registry_status,
                    "blocker": blocker,
                }
        return {
            "status": (
                "already_trained" if registry_status["status"] == "already_completed"
                else "ready"
            ),
            "training_ready": True,
            "trainer_invoked": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "training_key": training_key,
            "evaluation_generation_id": key_payload["evaluation_generation_id"],
            "holdout_cohort_sha256": cohort_sha,
            "holdout_registry": registry_status,
            "policy_sha256": policy_sha,
            "feature_contract_id": FEATURE_CONTRACT_ID,
            "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
            "predictor_columns": list(PREDICTOR_COLUMNS),
            "label_contract_id": LABEL_CONTRACT_ID,
            "label_contract_sha256": LABEL_CONTRACT_SHA256,
            "input_bundle": {key: value for key, value in inputs.items()
                             if key not in {"label_bundle_dir", "source_lineage"}},
            "split": split_report,
        }
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError) as error:
        writes = (error.writes_performed if isinstance(error, VerificationRunError)
                  else False)
        return {
            "status": "blocked",
            "training_ready": False,
            "trainer_invoked": False,
            "writes_performed": writes,
            "provider_requests_performed": False,
            "blocker": f"{type(error).__name__}:{str(error)[:180]}",
        }


def _threshold_free_metrics(
    labels: np.ndarray, probabilities: np.ndarray,
    retrospective_model: Any,
) -> dict[str, Any]:
    from sklearn.metrics import (
        average_precision_score,
        brier_score_loss,
        log_loss,
        roc_auc_score,
    )

    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=float)
    if (labels.size == 0 or np.unique(labels).size != 2
            or not np.isfinite(probabilities).all()
            or np.any(probabilities < 0) or np.any(probabilities > 1)):
        raise ValueError("threshold_free_metric_inputs_invalid")
    return {
        "rows": int(len(labels)),
        "positive_rows": int(labels.sum()),
        "negative_rows": int((labels == 0).sum()),
        "prevalence": float(labels.mean()),
        "average_precision": float(average_precision_score(labels, probabilities)),
        "brier": float(brier_score_loss(labels, probabilities)),
        "log_loss": float(log_loss(labels, probabilities, labels=[0, 1])),
        "roc_auc": float(roc_auc_score(labels, probabilities)),
        "calibration_slope_intercept": (
            retrospective_model.calibration_slope_intercept(labels, probabilities)
        ),
    }


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8", newline="\n")


def train(
    label_bundle_dir: Path | str,
    output_run_id: str | None = None,
    candidate_root: Path = CANDIDATE_ROOT,
    policy_path: Path = POLICY_PATH,
    seed: int | None = None,
    n_jobs: int | None = None,
) -> TrainingRunResult:
    """Train only after local artifact, label-proof, split, and support gates pass."""
    policy, policy_sha = _load_policy(policy_path)
    policy_seed = int(policy["training"]["random_seed"])
    if seed is not None and seed != policy_seed:
        raise ValueError("training_seed_must_match_versioned_policy")
    seed = policy_seed
    data, inputs = _load_label_bundle(Path(label_bundle_dir), candidate_root, policy)
    masks, split_report = assign_chronological_splits(data, policy)
    worker_count = n_jobs or max(1, min(8, os.cpu_count() or 1))
    key_payload = _training_key_payload(
        inputs, policy, policy_sha, seed, worker_count
    )
    training_key = _training_key(key_payload)
    run_id = f"operational_wildfire_{training_key}"
    final_dir = MODEL_ROOT.resolve() / run_id
    current_rows, test_rows, holdout_cohort_sha = _holdout_identity(
        data, masks, inputs
    )
    if output_run_id is not None and output_run_id != run_id:
        return TrainingRunResult(
            status="review_required", path=final_dir, training_key=training_key,
            writes_performed=False,
            blocker="requested_run_id_conflicts_with_deterministic_training_key",
        )
    if final_dir.exists() or final_dir.is_symlink():
        return _existing_run_result(
            final_dir, training_key, key_payload,
            holdout_cohort_sha256=holdout_cohort_sha,
            current_input_rows=current_rows, test_rows=test_rows,
            source_lineage=inputs["source_lineage"],
        )

    import wildfire_holdout_registry

    try:
        wildfire_holdout_registry.reserve_test_cohort(
            HOLDOUT_REGISTRY_PATH,
            generation_id=key_payload["evaluation_generation_id"],
            training_key=training_key,
            policy_sha256=policy_sha,
            label_manifest_sha256=inputs["label_manifest_sha256"],
            test_rows=test_rows,
            current_input_rows=current_rows,
            source_lineage=inputs["source_lineage"],
        )
    except wildfire_holdout_registry.HoldoutRegistryError as error:
        return TrainingRunResult(
            status="review_required", path=final_dir, training_key=training_key,
            writes_performed=False, blocker=error.code,
        )

    trainer_invoked = False
    try:
        import wildfire_risk_model as retrospective_model

        model_candidates: dict[str, Any] = {}
        estimators: dict[str, Any] = {}
        calibrators: dict[str, Any] = {}
        for kind in policy["training"]["model_candidates"]:
            train = data.loc[masks["train"]]
            calibration = data.loc[masks["calibration"]]
            validation = data.loc[masks["validation"]]
            x_train = train[list(PREDICTOR_COLUMNS)].to_numpy(dtype=np.float32)
            y_train = train["target"].to_numpy(dtype=np.int8)
            x_calibration = calibration[list(PREDICTOR_COLUMNS)].to_numpy(dtype=np.float32)
            y_calibration = calibration["target"].to_numpy(dtype=np.int8)
            x_validation = validation[list(PREDICTOR_COLUMNS)].to_numpy(dtype=np.float32)
            y_validation = validation["target"].to_numpy(dtype=np.int8)
            estimator = retrospective_model.make_estimator(
                kind, seed, y_train, worker_count
            )
            trainer_invoked = True
            estimator.fit(x_train, y_train)
            calibrator = retrospective_model.SigmoidProbabilityCalibrator().fit(
                estimator.predict_proba(x_calibration)[:, 1], y_calibration
            )
            validation_probabilities = calibrator.predict(
                estimator.predict_proba(x_validation)[:, 1]
            )
            validation_metrics = _threshold_free_metrics(
                y_validation, validation_probabilities, retrospective_model
            )
            result = {
                "validation_metrics": validation_metrics,
                "train_rows": int(len(train)),
                "train_positives": int(y_train.sum()),
                "calibration_rows": int(len(calibration)),
                "validation_rows": int(len(validation)),
                "feature_columns": list(PREDICTOR_COLUMNS),
            }
            estimators[kind] = estimator
            calibrators[kind] = calibrator
            model_candidates[kind] = result
    except Exception as error:
        if isinstance(error, ModelTrainingError):
            raise
        raise ModelTrainingError(
            f"model_fit_failure:{type(error).__name__}:{str(error)[:120]}",
            writes_performed=True, trainer_invoked=trainer_invoked,
        ) from error
    selected = min(model_candidates, key=lambda kind: (
        -model_candidates[kind]["validation_metrics"]["average_precision"], kind
    ))
    selection_lock = {
        "training_key": training_key,
        "evaluation_generation_id": key_payload["evaluation_generation_id"],
        "holdout_cohort_sha256": holdout_cohort_sha,
        "policy_id": policy["policy_id"],
        "policy_sha256": policy_sha,
        "label_bundle_sha256": inputs["label_manifest_sha256"],
        "candidate_models": list(policy["training"]["model_candidates"]),
        "selected_model": selected,
        "selection_metric": "validation_average_precision",
        "validation_average_precision": model_candidates[selected][
            "validation_metrics"]["average_precision"
        ],
        "predictor_columns": list(PREDICTOR_COLUMNS),
        "seed": seed,
        "written_before_test_scoring": True,
        "locked_at_utc": datetime.now(UTC).isoformat(),
    }

    operational_root = MODEL_ROOT.resolve()
    try:
        # mkdir may create the root; therefore every subsequent failure reports a write.
        operational_root.mkdir(parents=True, exist_ok=True)
        if not operational_root.is_dir():
            raise OSError("operational_model_root_unavailable")
        with tempfile.TemporaryDirectory(
                prefix=f".{run_id}.stage-", dir=operational_root) as temp_name:
            stage_dir = Path(temp_name)
            lock_path = stage_dir / "selection_locked_before_test.json"
            _write_json(lock_path, selection_lock)
            lock_sha = _sha256(lock_path)
            test = data.loc[masks["test"]].copy()
            raw = estimators[selected].predict_proba(
                test[list(PREDICTOR_COLUMNS)].to_numpy(dtype=np.float32)
            )[:, 1]
            probabilities = calibrators[selected].predict(raw)
            test_metrics = _threshold_free_metrics(
                test["target"].to_numpy(dtype=np.int8), probabilities,
                retrospective_model,
            )
            predictions = test[list(KEYS) + ["target", "label_status"]].copy()
            predictions["probability"] = probabilities.astype(np.float32)
            predictions_path = stage_dir / "heldout_test.parquet"
            predictions.to_parquet(predictions_path, index=False)
            model_path = stage_dir / "model.joblib"
            joblib.dump({"estimator": estimators[selected],
                         "calibrator": calibrators[selected],
                         "feature_columns": list(PREDICTOR_COLUMNS)}, model_path)
            report = {
                "schema_version": 1,
                "model_run_id": run_id,
                "training_key": training_key,
                "evaluation_generation_id": key_payload["evaluation_generation_id"],
                "holdout_cohort_sha256": holdout_cohort_sha,
                "model_type": selected,
                "row_counts": inputs["counts"],
                "split": split_report,
                "feature_contract_id": FEATURE_CONTRACT_ID,
                "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
                "label_contract_id": LABEL_CONTRACT_ID,
                "label_contract_sha256": LABEL_CONTRACT_SHA256,
                "predictor_columns": list(PREDICTOR_COLUMNS),
                "policy_id": policy["policy_id"],
                "policy_sha256": policy_sha,
                "validation_candidates": model_candidates,
                "selection_lock_sha256": lock_sha,
                "heldout_test_metrics": test_metrics,
                "deployment_status": policy["training"]["deployment_status"],
                "operational_use_allowed": policy["training"]["operational_use_allowed"],
                "test_predictions": predictions_path.name,
                "input_hashes": {
                    "label_manifest_sha256": inputs["label_manifest_sha256"],
                    "label_artifact_sha256": inputs["label_artifact_sha256"],
                    "maturity_proof_manifest_sha256": inputs["maturity_proof_manifest_sha256"],
                    "maturity_proofs_sha256": inputs["maturity_proofs_sha256"],
                    "opportunity_proof_sha256": inputs["opportunity_proof_sha256"],
                    "positive_proof_sha256": inputs["positive_proof_sha256"],
                    "candidates": inputs["source_lineage"],
                },
            }
            report_path = stage_dir / "report.json"
            _write_json(report_path, report)
            artifacts = {}
            for path in sorted(stage_dir.iterdir()):
                if path.is_file() and path.name != "manifest.json":
                    artifacts[path.name] = {
                        "bytes": path.stat().st_size,
                        "sha256": _sha256(path),
                    }
            run_manifest = {
                "schema_version": 1,
                "model_run_id": run_id,
                "training_key": training_key,
                "training_key_payload": key_payload,
                "evaluation_generation_id": key_payload["evaluation_generation_id"],
                "holdout_cohort_sha256": holdout_cohort_sha,
                "status": "complete",
                "training_ready": True,
                "trainer_invoked": True,
                "provider_requests_performed": False,
                "feature_contract_id": FEATURE_CONTRACT_ID,
                "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
                "label_contract_id": LABEL_CONTRACT_ID,
                "label_contract_sha256": LABEL_CONTRACT_SHA256,
                "policy_id": policy["policy_id"],
                "policy_sha256": policy_sha,
                "deployment_status": policy["training"]["deployment_status"],
                "operational_use_allowed": policy["training"]["operational_use_allowed"],
                "label_manifest_sha256": inputs["label_manifest_sha256"],
                "selection_lock_sha256": lock_sha,
                "artifacts": artifacts,
                "created_at_utc": datetime.now(UTC).isoformat(),
            }
            _write_json(stage_dir / "manifest.json", run_manifest)
            try:
                # Directory creation is an atomic no-overwrite claim. If a
                # concurrent writer won, verify its completed artifacts first.
                final_dir.mkdir()
            except FileExistsError:
                return _existing_run_result(
                    final_dir, training_key, key_payload,
                    holdout_cohort_sha256=holdout_cohort_sha,
                    current_input_rows=current_rows, test_rows=test_rows,
                    source_lineage=inputs["source_lineage"],
                    writes_performed=True,
                )
            for name in (
                "selection_locked_before_test.json", "heldout_test.parquet",
                "model.joblib", "report.json",
            ):
                os.rename(stage_dir / name, final_dir / name)
            # Manifest is the completion marker and is always published last.
            os.rename(stage_dir / "manifest.json", final_dir / "manifest.json")
            output_blocker = _completed_run_blocker(
                final_dir, training_key, key_payload, holdout_cohort_sha
            )
            if output_blocker is not None:
                raise ModelTrainingError(
                    f"completed_run_validation_failed:{output_blocker}",
                    writes_performed=True, trainer_invoked=trainer_invoked,
                )
            wildfire_holdout_registry.complete_reservation(
                HOLDOUT_REGISTRY_PATH,
                generation_id=key_payload["evaluation_generation_id"],
                training_key=training_key,
                manifest_path=final_dir / "manifest.json",
                model_root=MODEL_ROOT,
            )
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError) as error:
        if isinstance(error, ModelTrainingError):
            raise
        raise ModelTrainingError(
            f"model_output_failure:{type(error).__name__}:{str(error)[:120]}",
            writes_performed=True, trainer_invoked=trainer_invoked,
        ) from error
    return TrainingRunResult(
        status="complete", path=final_dir, training_key=training_key,
        writes_performed=True, trainer_invoked=trainer_invoked,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label-bundle", required=True,
                        help="bundle directory below data/wildfire_refresh/operational_settled_labels")
    parser.add_argument("--run-id", help="must equal the deterministic full-SHA run id")
    parser.add_argument("--execute", action="store_true",
                        help="train and write a model run after every gate passes")
    args = parser.parse_args(argv)
    bundle = LABEL_BUNDLE_ROOT / args.label_bundle
    if args.execute:
        try:
            result = train(bundle, output_run_id=args.run_id)
            print(json.dumps({
                "status": result.status,
                "model_run_dir": str(result.path),
                "training_key": result.training_key,
                "training_ready": result.status in {
                    "complete", "already_trained", "reservation_reconciled",
                },
                "holdout_reservation_reconciled": (
                    result.status == "reservation_reconciled"
                ),
                "trainer_invoked": result.trainer_invoked,
                "writes_performed": result.writes_performed,
                "provider_requests_performed": False,
                **({"blocker": result.blocker} if result.blocker else {}),
            }, indent=2))
            return 0 if result.status in {
                "complete", "already_trained", "reservation_reconciled",
            } else 2
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError) as error:
            writes = (error.writes_performed if isinstance(
                error, (ModelTrainingError, VerificationRunError)
            ) else False)
            print(json.dumps({"status": "blocked",
                              "blocker": f"{type(error).__name__}:{str(error)[:180]}",
                              "training_ready": False,
                              "trainer_invoked": getattr(error, "trainer_invoked", False),
                              "writes_performed": writes,
                              "provider_requests_performed": False}, indent=2))
            return 2
    result = create_plan(bundle)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result["status"] in {"ready", "already_trained"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
