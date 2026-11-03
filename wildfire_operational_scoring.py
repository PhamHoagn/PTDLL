"""Read-only preflight for prospective wildfire scoring.

This module deliberately stops before deserializing a model or producing scores.
It checks local candidate/model manifests, artifact hashes, contracts and policy
gates so a later scoring implementation has an explicit fail-closed boundary.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import build_operational_candidate as candidate_builder
from wildfire_prospective_contracts import (
    FEATURE_CONTRACT_ID,
    FEATURE_CONTRACT_SHA256,
    LABEL_CONTRACT_ID,
    LABEL_CONTRACT_SHA256,
    PREDICTOR_COLUMNS,
    REQUIRED_KEY_COLUMNS,
    PREDICTION_OUTPUT_CONTRACT_ID,
    audit_prediction_output_contract,
    candidate_contract_fields,
    candidate_matches_contract,
)


ROOT = Path(__file__).resolve().parent
CANDIDATE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_candidates"
MODEL_ROOT = ROOT / "data" / "wildfire_risk_models" / "operational"
POLICY_PATH = ROOT / "contracts" / "operational_wildfire_evaluation_policy_v1.json"
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
SHA256 = re.compile(r"[a-fA-F0-9]{64}\Z")
UTC = timezone.utc
MAX_CANDIDATE_ROWS = 200_000
MAX_CANDIDATE_ARTIFACT_BYTES = 512 * 1024 * 1024
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_MODEL_RUN_BYTES = 2 * 1024 * 1024 * 1024
MAX_HOLDOUT_ROWS = 2_000_000
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _read_json_record(path: Path) -> tuple[dict[str, Any], str]:
    with path.open("rb") as stream:
        raw = stream.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES:
        raise ValueError("manifest_too_large")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    if not isinstance(value, dict):
        raise ValueError("json_object_required")
    return value, hashlib.sha256(raw).hexdigest()


def _read_json(path: Path) -> dict[str, Any]:
    return _read_json_record(path)[0]


def _sha256_bounded(path: Path, max_bytes: int) -> str:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            total += len(block)
            if total > max_bytes:
                raise ValueError("artifact_size_limit_exceeded")
            digest.update(block)
    return digest.hexdigest()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _safe_id(value: str | None, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not SAFE_ID.fullmatch(value):
        raise ValueError(f"{field}_invalid")
    return value


def _confined_project_path(path: Path, field: str) -> Path:
    root = ROOT.resolve()
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise ValueError(f"{field}_outside_project") from error
    current = root
    for part in relative.parts:
        current = current / part
        info = current.lstat()
        if (stat.S_ISLNK(info.st_mode)
                or bool(getattr(info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)):
            raise ValueError(f"{field}_reparse_point_forbidden")
        resolved = current.resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise ValueError(f"{field}_outside_project")
    resolved_path = absolute.resolve(strict=True)
    if resolved_path == root or not resolved_path.is_relative_to(root):
        raise ValueError(f"{field}_path_invalid")
    return resolved_path


def _root_child(root: Path, child_name: str, field: str) -> Path:
    resolved_root = _confined_project_path(root, f"{field}_root")
    resolved_child = _confined_project_path(root / child_name, field)
    if (resolved_child == resolved_root or resolved_child.parent != resolved_root):
        raise ValueError(f"{field}_path_invalid")
    return resolved_child


def _confined_file(base: Path, relative: Any, field: str) -> Path:
    if (not isinstance(relative, str) or not relative
            or Path(relative).is_absolute() or ".." in Path(relative).parts):
        raise ValueError(f"{field}_path_invalid")
    path = _confined_project_path(base / relative, field)
    if not path.is_relative_to(base.resolve()) or path == base.resolve():
        raise ValueError(f"{field}_path_invalid")
    if not path.is_file():
        raise ValueError(f"{field}_file_missing")
    return path


def _utc(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field}_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.astimezone(UTC)


def _check_policy() -> tuple[dict[str, Any] | None, str | None, list[str]]:
    blockers: list[str] = []
    try:
        policy_path = _confined_project_path(POLICY_PATH, "evaluation_policy")
        policy, policy_sha = _read_json_record(policy_path)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        return None, None, ["evaluation_policy_unreadable"]

    schema_version = policy.get("schema_version")
    if (not isinstance(schema_version, int) or isinstance(schema_version, bool)
            or schema_version != 1
            or policy.get("policy_id") != "operational_wildfire_evaluation_policy_v1"
            or policy.get("feature_contract_id") != FEATURE_CONTRACT_ID
            or policy.get("label_contract_id") != LABEL_CONTRACT_ID):
        blockers.append("evaluation_policy_contract_mismatch")
    if policy.get("policy_status") != "active":
        blockers.append("evaluation_policy_inactive")
    training = policy.get("training")
    if not isinstance(training, dict):
        blockers.append("evaluation_policy_training_invalid")
    else:
        if training.get("operational_use_allowed") is not True:
            blockers.append("operational_use_not_authorized_by_policy")
        if training.get("deployment_status") != "approved_for_operational_use":
            blockers.append("policy_deployment_status_not_approved")
    try:
        import train_operational_wildfire_model as trainer

        trainer._validate_policy(policy, project_root=ROOT)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError):
        blockers.append("evaluation_policy_schema_or_pins_invalid")
    return policy, policy_sha, blockers


def _check_candidate(candidate_id: str | None) -> tuple[dict[str, Any] | None, list[str]]:
    if candidate_id is None:
        return None, ["candidate_id_required"]
    blockers: list[str] = []
    try:
        candidate_dir = _root_child(CANDIDATE_ROOT, candidate_id, "candidate")
        manifest_path = _confined_file(candidate_dir, "manifest.json", "candidate_manifest")
        manifest, manifest_sha = _read_json_record(manifest_path)
    except FileNotFoundError:
        return None, ["candidate_not_found"]
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        return None, ["candidate_manifest_missing_or_invalid"]

    if (manifest.get("candidate_id") != candidate_id
            or manifest.get("source_vintage_id") != candidate_id
            or manifest.get("status") != "candidate_only"
            or manifest.get("training_ready") is not False
            or not candidate_matches_contract(manifest)):
        blockers.append("candidate_manifest_contract_or_identity_mismatch")

    try:
        issue = _utc(manifest.get("issue_time_utc"), "candidate_issue_time")
        window = manifest.get("target_window")
        if not isinstance(window, dict):
            raise ValueError("candidate_target_window_invalid")
        start = _utc(window.get("start_inclusive_utc"), "candidate_target_start")
        end = _utc(window.get("end_exclusive_utc"), "candidate_target_end")
        if (start != issue or end - start != timedelta(hours=24)
                or window.get("horizon_hours") != 24):
            blockers.append("candidate_target_window_mismatch")
    except ValueError:
        blockers.append("candidate_target_window_invalid")

    source = manifest.get("source_archive")
    gold = manifest.get("gold_reference")
    if (not isinstance(source, dict) or not isinstance(gold, dict)
            or any(not isinstance(item, str) or not SHA256.fullmatch(item)
                   for item in (source.get("archive_manifest_sha256"),
                                source.get("weather_response_sha256"),
                                source.get("weather_hourly_sha256"),
                                source.get("firms_availability_response_sha256"),
                                gold.get("gold_manifest_sha256"),
                                gold.get("gold_grid_sha256")))):
        blockers.append("candidate_lineage_pins_invalid")
    weather = manifest.get("weather")
    if (not isinstance(weather, dict)
            or weather.get("response_received_by_issue_time") is not True):
        blockers.append("candidate_forecast_not_available_by_issue_time")

    artifact_hash_verified = False
    source_rebuilt_and_matched = False
    try:
        artifacts = manifest.get("artifacts")
        if (not isinstance(artifacts, list) or len(artifacts) != 1
                or not isinstance(artifacts[0], dict)
                or artifacts[0].get("path") != "candidate.parquet"):
            raise ValueError("candidate_artifact_inventory_invalid")
        record = artifacts[0]
        artifact_path = _confined_file(candidate_dir, record.get("path"), "candidate_artifact")
        expected_sha = record.get("sha256")
        expected_bytes = record.get("bytes")
        if (not isinstance(expected_sha, str) or not SHA256.fullmatch(expected_sha)
                or not isinstance(expected_bytes, int) or isinstance(expected_bytes, bool)
                or expected_bytes < 0 or expected_bytes > MAX_CANDIDATE_ARTIFACT_BYTES
                or artifact_path.stat().st_size != expected_bytes
                or _sha256_bounded(
                    artifact_path, MAX_CANDIDATE_ARTIFACT_BYTES
                ) != expected_sha):
            raise ValueError("candidate_artifact_hash_mismatch")
        artifact_hash_verified = True

        row_count = manifest.get("row_count")
        if (not isinstance(row_count, int) or isinstance(row_count, bool)
                or row_count <= 0 or row_count > MAX_CANDIDATE_ROWS):
            blockers.append("candidate_row_count_invalid")
            raise ValueError("candidate_row_count_invalid")

        import numpy as np
        import pandas as pd
        import pyarrow as pa
        import pyarrow.parquet as pq

        required_columns = [
            *REQUIRED_KEY_COLUMNS, *PREDICTOR_COLUMNS,
            "target_start_utc", "target_end_exclusive_utc",
            "weather_available_at_utc", "label_detection_any",
        ]
        parquet_file = pq.ParquetFile(artifact_path)
        schema = parquet_file.schema_arrow
        if (not set(required_columns).issubset(schema.names)
                or len(schema.names) != len(set(schema.names))):
            raise ValueError("candidate_parquet_schema_invalid")
        for column in ("grid_id", "source_vintage_id"):
            if not pa.types.is_string(schema.field(column).type):
                raise ValueError("candidate_parquet_key_type_invalid")
        for column in (
            "issue_time_utc", "target_start_utc", "target_end_exclusive_utc",
            "weather_available_at_utc",
        ):
            timestamp_type = schema.field(column).type
            if (not pa.types.is_timestamp(timestamp_type)
                    or timestamp_type.tz != "UTC"):
                raise ValueError("candidate_parquet_timestamp_type_invalid")
        for column in PREDICTOR_COLUMNS:
            predictor_type = schema.field(column).type
            if not pa.types.is_float32(predictor_type):
                raise ValueError("candidate_parquet_predictor_type_invalid")
        artifact_rows = record.get("rows")
        if (parquet_file.metadata.num_rows != row_count
                or not isinstance(artifact_rows, int)
                or isinstance(artifact_rows, bool)
                or artifact_rows != row_count):
            raise ValueError("candidate_parquet_row_count_invalid")

        frame = pd.read_parquet(artifact_path, columns=required_columns)
        if len(frame) != row_count:
            blockers.append("candidate_row_count_mismatch")
        if frame.loc[:, list(REQUIRED_KEY_COLUMNS)].isna().any().any():
            blockers.append("candidate_key_nulls")
        if (not frame["grid_id"].map(
                lambda value: isinstance(value, str) and bool(value.strip())
        ).all()):
            blockers.append("candidate_grid_ids_invalid")
        if frame.duplicated(subset=list(REQUIRED_KEY_COLUMNS)).any():
            blockers.append("candidate_duplicate_keys")
        if not frame.empty:
            issue_values = pd.to_datetime(frame["issue_time_utc"], utc=True, errors="coerce")
            if issue_values.isna().any() or not issue_values.eq(issue).all():
                blockers.append("candidate_issue_time_rows_mismatch")
            start_values = pd.to_datetime(
                frame["target_start_utc"], utc=True, errors="coerce"
            )
            end_values = pd.to_datetime(
                frame["target_end_exclusive_utc"], utc=True, errors="coerce"
            )
            if (start_values.isna().any() or end_values.isna().any()
                    or not start_values.eq(issue).all()
                    or not (end_values == issue + pd.Timedelta(hours=24)).all()):
                blockers.append("candidate_row_target_window_mismatch")
            weather = manifest.get("weather")
            response_received_at = _utc(
                weather.get("response_received_at_utc")
                if isinstance(weather, dict) else None,
                "candidate_weather_response_time",
            )
            available_values = pd.to_datetime(
                frame["weather_available_at_utc"], utc=True, errors="coerce"
            )
            if (response_received_at > issue or available_values.isna().any()
                    or not available_values.eq(response_received_at).all()
                    or not available_values.le(issue).all()):
                blockers.append("candidate_weather_availability_mismatch")
            vintage_values = frame["source_vintage_id"].astype("string")
            if vintage_values.isna().any() or not vintage_values.eq(candidate_id).all():
                blockers.append("candidate_vintage_rows_mismatch")
            if frame["label_detection_any"].notna().any():
                blockers.append("candidate_labels_must_remain_unset")
        if any(str(frame[column].dtype) != "float32" for column in PREDICTOR_COLUMNS):
            blockers.append("candidate_predictor_dtype_mismatch")
        matrix = frame.loc[:, list(PREDICTOR_COLUMNS)].apply(
            pd.to_numeric, errors="coerce"
        ).to_numpy(dtype="float64")
        if not np.isfinite(matrix).all():
            blockers.append("candidate_predictors_missing_or_nonfinite")
        eligible_cells = gold.get("eligible_cells") if isinstance(gold, dict) else None
        if (not isinstance(eligible_cells, int) or isinstance(eligible_cells, bool)
                or eligible_cells != row_count):
            blockers.append("candidate_gold_cell_coverage_mismatch")

        _confined_project_path(
            candidate_builder.ARCHIVE_ROOT, "candidate_source_root"
        )
        _confined_project_path(
            candidate_builder.ARCHIVE_ROOT / candidate_id,
            "candidate_source_archive",
        )
        _confined_project_path(
            candidate_builder.WILDFIRE_DATA_ROOT, "candidate_gold_root"
        )
        gold_run_id = gold.get("gold_run_id") if isinstance(gold, dict) else None
        if not isinstance(gold_run_id, str) or not SAFE_ID.fullmatch(gold_run_id):
            raise ValueError("candidate_gold_run_id_invalid")
        _confined_project_path(
            candidate_builder.WILDFIRE_DATA_ROOT / gold_run_id,
            "candidate_gold_run",
        )

        expected_columns = [
            *REQUIRED_KEY_COLUMNS, *PREDICTOR_COLUMNS,
            "target_start_utc", "target_end_exclusive_utc",
            "weather_available_at_utc", "label_detection_any",
        ]
        expected_fields = (
            "schema_version", "candidate_id", *candidate_contract_fields().keys(),
            "status", "training_ready", "row_count", "issue_time_utc",
            "target_window", "source_vintage_id", "source_archive", "gold_reference",
            "weather", "label", "static_source_availability_verified",
        )
        rebuilt_frame, rebuilt_manifest = candidate_builder.build_candidate(candidate_id)
        manifest_rebuilt_matches = not any(
            manifest.get(key) != rebuilt_manifest.get(key) for key in expected_fields
        )
        if not manifest_rebuilt_matches:
            blockers.append("candidate_manifest_source_rebuild_mismatch")
        actual = frame.loc[:, expected_columns].sort_values(
            list(REQUIRED_KEY_COLUMNS), kind="stable"
        ).reset_index(drop=True)
        rebuilt = rebuilt_frame.loc[:, expected_columns].sort_values(
            list(REQUIRED_KEY_COLUMNS), kind="stable"
        ).reset_index(drop=True)
        pd.testing.assert_frame_equal(
            actual, rebuilt, check_dtype=False, check_exact=True,
        )
        source_rebuilt_and_matched = manifest_rebuilt_matches
    except MemoryError:
        raise
    except Exception:
        blockers.append("candidate_artifact_unreadable_or_invalid")

    return {
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha,
        "row_count": manifest.get("row_count"),
        "feature_contract_id": manifest.get("feature_contract_id"),
        "feature_contract_sha256": manifest.get("feature_contract_sha256"),
        "artifact_hash_verified": artifact_hash_verified,
        "source_rebuilt_and_matched": source_rebuilt_and_matched,
    }, blockers


def _holdout_registry_completion_verified(
    model_dir: Path, manifest: dict[str, Any],
) -> bool:
    """Require the separate append-only registry to attest run completion."""
    try:
        import pandas as pd
        import pyarrow as pa
        import pyarrow.parquet as pq
        import train_operational_wildfire_model as trainer
        import wildfire_holdout_registry as holdout_registry

        registry_path = _confined_project_path(
            trainer.HOLDOUT_REGISTRY_PATH, "holdout_registry"
        )
        model_root = _confined_project_path(MODEL_ROOT, "model_root")
        test_path = _confined_file(model_dir, "heldout_test.parquet", "heldout_test")
        parquet_file = pq.ParquetFile(test_path)
        schema = parquet_file.schema_arrow
        row_count = parquet_file.metadata.num_rows
        if row_count <= 0 or row_count > MAX_HOLDOUT_ROWS:
            return False
        if (not pa.types.is_string(schema.field("grid_id").type)
                or not pa.types.is_string(schema.field("source_vintage_id").type)):
            return False
        issue_type = schema.field("issue_time_utc").type
        if not pa.types.is_timestamp(issue_type) or issue_type.tz != "UTC":
            return False
        frame = pd.read_parquet(
            test_path, columns=["grid_id", "issue_time_utc", "source_vintage_id"]
        )
        if (len(frame) != row_count or frame.isna().any().any()
                or frame.duplicated(subset=list(REQUIRED_KEY_COLUMNS)).any()
                or not frame["grid_id"].map(
                    lambda value: isinstance(value, str) and bool(value.strip())
                ).all()):
            return False

        training_payload = manifest.get("training_key_payload")
        if not isinstance(training_payload, dict):
            return False
        inputs = training_payload.get("inputs")
        if not isinstance(inputs, dict):
            return False
        source_lineage = inputs.get("source_lineage")
        if not isinstance(source_lineage, dict):
            return False
        test_rows: list[dict[str, str]] = []
        for row in frame.itertuples(index=False):
            issue = pd.Timestamp(row.issue_time_utc)
            if issue.tzinfo is None or issue.utcoffset() != timedelta(0):
                return False
            issue = issue.tz_convert("UTC")
            test_rows.append({
                "grid_id": str(row.grid_id),
                "issue_time_utc": issue.isoformat(),
                "source_vintage_id": str(row.source_vintage_id),
                "target_start_utc": issue.isoformat(),
                "target_end_exclusive_utc": (
                    issue + pd.Timedelta(hours=24)
                ).isoformat(),
            })

        generation_id = manifest.get("evaluation_generation_id")
        training_key = manifest.get("training_key")
        policy_sha = manifest.get("policy_sha256")
        label_manifest_sha = manifest.get("label_manifest_sha256")
        if any(not isinstance(value, str) or not SHA256.fullmatch(value)
               for value in (generation_id, training_key, policy_sha, label_manifest_sha)):
            return False
        completion = holdout_registry.lookup_completed(
            registry_path,
            generation_id=generation_id,
            training_key=training_key,
            policy_sha256=policy_sha,
            label_manifest_sha256=label_manifest_sha,
            test_rows=test_rows,
            source_lineage=source_lineage,
            model_root=model_root,
        )
        manifest_path = _confined_file(model_dir, "manifest.json", "model_manifest")
        expected_relative = manifest_path.relative_to(model_root).as_posix()
        return bool(
            completion is not None
            and completion.get("status") == "already_completed"
            and completion.get("cohort_sha256") == manifest.get("holdout_cohort_sha256")
            and completion.get("manifest_relative_path") == expected_relative
            and completion.get("manifest_sha256") == _sha256_bounded(
                manifest_path, MAX_MANIFEST_BYTES
            )
        )
    except MemoryError:
        raise
    except Exception:
        return False


def _check_model(model_id: str | None, policy: dict[str, Any] | None,
                 policy_sha: str | None) -> tuple[dict[str, Any] | None, list[str]]:
    if model_id is None:
        return None, ["model_id_required"]
    blockers: list[str] = []
    try:
        model_dir = _root_child(MODEL_ROOT, model_id, "model")
        manifest_path = _confined_file(model_dir, "manifest.json", "model_manifest")
        manifest, manifest_sha = _read_json_record(manifest_path)
    except FileNotFoundError:
        return None, ["model_not_found"]
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        return None, ["model_manifest_missing_or_invalid"]

    schema_version = manifest.get("schema_version")
    if (not isinstance(schema_version, int) or isinstance(schema_version, bool)
            or schema_version != 1
            or manifest.get("model_run_id") != model_id or manifest.get("status") != "complete"
            or manifest.get("training_ready") is not True
            or manifest.get("trainer_invoked") is not True
            or manifest.get("provider_requests_performed") is not False):
        blockers.append("model_manifest_not_training_ready")
    if (manifest.get("feature_contract_id") != FEATURE_CONTRACT_ID
            or manifest.get("feature_contract_sha256") != FEATURE_CONTRACT_SHA256
            or manifest.get("label_contract_id") != LABEL_CONTRACT_ID
            or manifest.get("label_contract_sha256") != LABEL_CONTRACT_SHA256):
        blockers.append("model_contract_pin_mismatch")
    if (not isinstance(policy, dict) or not isinstance(policy_sha, str)
            or manifest.get("policy_id") != policy.get("policy_id")
            or manifest.get("policy_sha256") != policy_sha):
        blockers.append("model_policy_pin_mismatch")
    if (manifest.get("operational_use_allowed") is not True
            or manifest.get("deployment_status") != "approved_for_operational_use"):
        blockers.append("model_not_approved_for_operational_use")

    model_run_integrity_verified = False
    try:
        import train_operational_wildfire_model as trainer

        artifacts = manifest.get("artifacts")
        expected_names = {
            "selection_locked_before_test.json", "heldout_test.parquet",
            "model.joblib", "report.json",
        }
        if not isinstance(artifacts, dict) or set(artifacts) != expected_names:
            raise ValueError("model_artifact_inventory_invalid")
        total_bytes = 0
        for name in expected_names:
            record = artifacts[name]
            if (not isinstance(record, dict) or set(record) != {"bytes", "sha256"}
                    or not isinstance(record.get("bytes"), int)
                    or isinstance(record.get("bytes"), bool) or record["bytes"] < 0
                    or not isinstance(record.get("sha256"), str)
                    or not SHA256.fullmatch(record["sha256"])):
                raise ValueError("model_artifact_record_invalid")
            total_bytes += record["bytes"]
            if total_bytes > MAX_MODEL_RUN_BYTES:
                raise ValueError("model_run_artifact_size_limit_exceeded")
            artifact_path = _confined_file(model_dir, name, "model_artifact")
            if artifact_path.stat().st_size != record["bytes"]:
                raise ValueError("model_artifact_size_mismatch")

        training_key = manifest.get("training_key")
        training_payload = manifest.get("training_key_payload")
        holdout_sha256 = manifest.get("holdout_cohort_sha256")
        if (not isinstance(training_key, str) or not SHA256.fullmatch(training_key)
                or not isinstance(training_payload, dict)
                or not isinstance(holdout_sha256, str)
                or not SHA256.fullmatch(holdout_sha256)):
            raise ValueError("model_training_identity_invalid")
        model_blocker = trainer._completed_run_blocker(
            model_dir, training_key, training_payload, holdout_sha256,
        )
        if model_blocker is not None:
            raise ValueError("model_completed_run_invalid")
        model_run_integrity_verified = True
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError):
        blockers.append("model_completed_run_integrity_unverified")

    registry_completion_verified = (
        model_run_integrity_verified
        and _holdout_registry_completion_verified(model_dir, manifest)
    )
    if not registry_completion_verified:
        blockers.append("holdout_registry_completion_unverified")

    return {
        "model_id": model_id,
        "manifest_sha256": manifest_sha,
        "feature_contract_id": manifest.get("feature_contract_id"),
        "feature_contract_sha256": manifest.get("feature_contract_sha256"),
        "completed_run_integrity_verified": model_run_integrity_verified,
        "holdout_registry_completion_verified": registry_completion_verified,
        "model_deserialized": False,
    }, blockers


def create_plan(candidate_id: str | None = None,
                model_id: str | None = None) -> dict[str, Any]:
    """Check local scoring inputs; never loads the model or creates score output."""
    blockers: list[str] = []
    try:
        candidate_id = _safe_id(candidate_id, "candidate_id")
    except ValueError as error:
        candidate_id = None
        blockers.append(str(error))
    try:
        model_id = _safe_id(model_id, "model_id")
    except ValueError as error:
        model_id = None
        blockers.append(str(error))

    policy, policy_sha, policy_blockers = _check_policy()
    output_contract = audit_prediction_output_contract(policy, policy_sha)
    if output_contract.get("required_feature_contract_id") != FEATURE_CONTRACT_ID:
        blockers.append("scoring_feature_contract_version_unsupported")
    candidate, candidate_blockers = _check_candidate(candidate_id)
    model, model_blockers = _check_model(model_id, policy, policy_sha)
    blockers.extend(policy_blockers)
    blockers.extend(output_contract.get("blockers", []))
    blockers.extend(candidate_blockers)
    blockers.extend(model_blockers)

    return {
        "schema_version": 1,
        "command": "scoring-plan",
        "status": "blocked" if blockers else "preflight_ready_execution_disabled",
        "candidate": candidate,
        "model": model,
        "policy": {
            "policy_id": policy.get("policy_id") if policy else None,
            "policy_status": policy.get("policy_status") if policy else None,
            "sha256": policy_sha,
            "operational_use_allowed": (
                policy.get("training", {}).get("operational_use_allowed")
                if policy and isinstance(policy.get("training"), dict) else None
            ),
        },
        "contract": {
            "feature_contract_id": FEATURE_CONTRACT_ID,
            "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
            "required_output_feature_contract_id": output_contract.get(
                "required_feature_contract_id"
            ),
            "required_output_feature_contract_sha256": output_contract.get(
                "required_feature_contract_sha256"
            ),
            "label_contract_id": LABEL_CONTRACT_ID,
            "label_contract_sha256": LABEL_CONTRACT_SHA256,
            "prediction_output_contract_id": PREDICTION_OUTPUT_CONTRACT_ID,
            "prediction_output_contract_sha256": output_contract.get("sha256"),
            "risk_threshold_policy_sha256": output_contract.get(
                "risk_threshold_policy_sha256"
            ),
            "predictor_columns": list(PREDICTOR_COLUMNS),
        },
        "output_contract": output_contract,
        "acceptance": {
            "status": "not_evaluated",
            "forecast_accepted": False,
            "validation_thresholds_verified": False,
            "runtime_scoring_verified": False,
            "published_run_verified": False,
        },
        "blockers": list(dict.fromkeys(blockers)),
        "execution": {
            "scores_computed": False,
            "scores_written": 0,
            "model_deserialized": False,
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "writes_performed": False,
            "published_output": False,
        },
    }


def create_output_contract_plan() -> dict[str, Any]:
    """Audit score-output design and policy pins without candidate/model reads."""
    policy, policy_sha, policy_blockers = _check_policy()
    output_contract = audit_prediction_output_contract(policy, policy_sha)
    blockers = list(policy_blockers)
    blockers.extend(output_contract.get("blockers", []))
    return {
        "schema_version": 1,
        "command": "output-contract-plan",
        "status": "blocked" if blockers else "contract_ready",
        "policy": {
            "policy_id": policy.get("policy_id") if policy else None,
            "policy_status": policy.get("policy_status") if policy else None,
            "sha256": policy_sha,
        },
        "output_contract": output_contract,
        "blockers": list(dict.fromkeys(blockers)),
        "acceptance": {
            "status": "not_evaluated",
            "forecast_accepted": False,
            "serving_authorized": False,
        },
        "execution": {
            "candidate_read": False,
            "model_deserialized": False,
            "scores_computed": False,
            "scores_written": 0,
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "writes_performed": False,
            "published_output": False,
        },
    }
