"""Fetch/build forest Gold data, enforce quality gates, and train a model.

The default invocation is a no-write dry run. Pass ``--execute`` to contact
source APIs and write a new immutable Gold/model run under the project data
directory. Use ``--gold-run-id`` to train from an existing local Gold run
without making network requests. Use ``--resume-from-refresh-run-id`` to create
a new orchestration run from a prior failed run: verified completed Gold is
reused offline; a partial Gold run is offered only as a verified source cache.
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from pathlib import PurePosixPath
from typing import Any

from dotenv import dotenv_values
import pandas as pd

from wildfire_risk_model import MODEL_ROOT, PARTITION_YEARS, safe_model_run_id, train, validate_gold_run


ROOT = Path(__file__).resolve().parent
REFRESH_ROOT = ROOT / "data" / "wildfire_refresh"
LOCK_PATH = REFRESH_ROOT / ".refresh.lock"
UTC = timezone.utc


def save_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(temp, path)


def safe_id(value: str, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"invalid_{field}")
    reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                *(f"LPT{i}" for i in range(1, 10))}
    windows_stem = value.split(".", 1)[0].upper()
    if (value in {".", ".."} or value.endswith((".", " ")) or windows_stem in reserved
            or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
                   for ch in value)):
        raise ValueError(f"invalid_{field}")
    return value


def safe_source_run_ids(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("invalid_reuse_source_run_id")
    run_ids = [part.strip() for part in value.split(",")]
    if any(not run_id for run_id in run_ids):
        raise ValueError("invalid_reuse_source_run_id")
    safe_ids = [safe_id(run_id, "reuse_source_run_id") for run_id in run_ids]
    if len({run_id.casefold() for run_id in safe_ids}) != len(safe_ids):
        raise ValueError("duplicate_reuse_source_run_id")
    return ",".join(safe_ids)


def _lock_file(fd: int) -> None:
    if os.name == "nt":
        import msvcrt
        if os.fstat(fd).st_size == 0:
            os.write(fd, b"\0")
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_file(fd: int) -> None:
    if os.name == "nt":
        import msvcrt
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_UN)


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_ulong]
        kernel32.WaitForSingleObject.restype = ctypes.c_ulong
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
        if not handle:
            return ctypes.get_last_error() != 87  # ERROR_INVALID_PARAMETER means no such PID.
        try:
            return kernel32.WaitForSingleObject(handle, 0) == 0x00000102  # WAIT_TIMEOUT
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def refresh_lock_is_held() -> bool:
    if not LOCK_PATH.exists():
        return False
    try:
        fd = os.open(LOCK_PATH, os.O_CREAT | os.O_RDWR)
    except OSError:
        return True
    try:
        try:
            _lock_file(fd)
        except OSError:
            return True
        return False
    finally:
        try:
            _unlock_file(fd)
        except OSError:
            pass
        os.close(fd)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_artifact_path(base: Path, name: str, containment_root: Path) -> Path:
    if not isinstance(name, str) or not name:
        raise ValueError("artifact_path_missing")
    normalized = name.replace("\\", "/")
    raw_parts = normalized.split("/")
    reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                *(f"LPT{i}" for i in range(1, 10))}
    if (any(part in {"", ".", ".."} or part.endswith((".", " ")) or ":" in part
            or part.split(".", 1)[0].upper() in reserved for part in raw_parts)):
        raise ValueError("artifact_path_invalid")
    relative = PurePosixPath(normalized)
    if relative.is_absolute():
        raise ValueError("artifact_path_invalid")
    path = (base / Path(*relative.parts)).resolve()
    if not path.is_relative_to(containment_root.resolve()):
        raise ValueError("artifact_path_outside_run_directory")
    return path


def verify_artifact_inventory(entries: dict[str, Any], base: Path,
                              containment_root: Path) -> dict[str, int]:
    if not isinstance(entries, dict) or not entries:
        raise ValueError("artifact_inventory_missing")
    verified: set[Path] = set()
    total_bytes = 0
    for name, metadata in entries.items():
        path = _safe_artifact_path(base, name, containment_root)
        if path in verified:
            raise ValueError("artifact_inventory_duplicate_path")
        if not path.is_file():
            raise FileNotFoundError(f"artifact_missing_{name}")
        if not isinstance(metadata, dict):
            raise ValueError(f"artifact_metadata_invalid_{name}")
        expected_bytes = metadata.get("bytes")
        expected_sha256 = metadata.get("sha256")
        if not isinstance(expected_bytes, int) or expected_bytes < 0:
            raise ValueError(f"artifact_size_invalid_{name}")
        if not isinstance(expected_sha256, str) or len(expected_sha256) != 64:
            raise ValueError(f"artifact_sha256_invalid_{name}")
        if path.stat().st_size != expected_bytes:
            raise ValueError(f"artifact_size_mismatch_{name}")
        if sha256_file(path) != expected_sha256.lower():
            raise ValueError(f"artifact_sha256_mismatch_{name}")
        verified.add(path)
        total_bytes += expected_bytes
    return {"verified_files": len(verified), "verified_bytes": total_bytes}


def verify_gold_outputs(run_path: Path, manifest: dict[str, Any]) -> dict[str, int]:
    if not run_path.resolve().is_relative_to((ROOT / "data" / "wildfire_risk").resolve()):
        raise ValueError("gold_run_path_outside_data_root")
    inventory = manifest.get("outputs")
    if not isinstance(inventory, list) or not inventory:
        raise ValueError("gold_output_inventory_missing")
    entries: dict[str, Any] = {}
    for item in inventory:
        if not isinstance(item, dict) or "name" not in item:
            raise ValueError("gold_output_inventory_entry_invalid")
        name = item["name"]
        if name in entries:
            raise ValueError("gold_output_inventory_duplicate_path")
        entries[name] = item
    verified = verify_artifact_inventory(entries, ROOT, run_path)
    required = {"gold/data_dictionary.json", "gold/grid_5000m.parquet",
                "quality_report.json", "source_manifest.json"}
    for year in PARTITION_YEARS:
        required.add(f"gold/grid_daily_features/issue_year={year}/part-0.parquet")
        required.add(f"gold/grid_daily_labels/issue_year={year}/part-0.parquet")
    listed = set()
    for name in entries:
        path = _safe_artifact_path(ROOT, name, run_path)
        listed.add(path.relative_to(run_path.resolve()).as_posix())
    missing = sorted(required - listed)
    if missing:
        raise ValueError(f"gold_required_outputs_missing_{','.join(missing)}")
    manifest_path = run_path / "manifest.json"
    return {**verified, "manifest_sha256": sha256_file(manifest_path)}


def verify_model_outputs(model_path: Path, report: dict[str, Any], gold_run_id: str,
                         *, require_integrity: bool = False) -> dict[str, Any]:
    if not model_path.resolve().is_relative_to((ROOT / "data" / "wildfire_risk_models").resolve()):
        raise ValueError("model_run_path_outside_data_root")
    if report.get("status") != "complete":
        raise ValueError("model_report_not_complete")
    if report.get("gold_run_id") != gold_run_id:
        raise ValueError("model_report_gold_run_mismatch")
    if report.get("retrospective_only") is not True:
        raise ValueError("model_report_not_marked_retrospective")
    if report.get("artifact_reproducibility", {}).get("verified") is not True:
        raise ValueError("model_artifact_reproducibility_unverified")
    report_path = model_path / "report.json"
    if not report_path.is_file() or json.loads(report_path.read_text(encoding="utf-8")) != report:
        raise ValueError("model_report_content_mismatch")
    inventory = report.get("artifacts")
    verified = verify_artifact_inventory(inventory, model_path, model_path)
    inventory_paths = {
        _safe_artifact_path(model_path, name, model_path).relative_to(model_path.resolve()).as_posix()
        for name in inventory
    }
    predictions = report.get("predictions", {})
    if not isinstance(predictions, dict):
        raise ValueError("model_prediction_artifacts_missing")
    referenced = [report.get("evaluation_file"), predictions.get("heldout_test_parquet"),
                  predictions.get("heldout_latest_day_geojson"), report.get("model_artifact")]
    if any(not isinstance(name, str) or not name.strip() for name in referenced):
        raise ValueError("model_referenced_artifact_missing")
    for name in referenced:
        path = _safe_artifact_path(ROOT, name, model_path)
        relative = path.relative_to(model_path.resolve()).as_posix()
        if relative not in inventory_paths:
            raise ValueError(f"model_referenced_artifact_not_in_inventory_{relative}")
    required_outputs = {"evaluation.json", "model.joblib", "predictions/heldout_test.parquet",
                        "predictions/heldout_test_latest_day.geojson", "reliability_test.png",
                        "reproducibility_check.json"}
    evaluation_metadata = report.get("evaluation")
    if not isinstance(evaluation_metadata, dict):
        raise ValueError("model_evaluation_missing")
    if evaluation_metadata.get("spatial_holdout") is not None:
        required_outputs.add("spatial_holdout_model.joblib")
    missing = sorted(required_outputs - inventory_paths)
    if missing:
        raise ValueError(f"model_required_outputs_missing_{','.join(missing)}")
    evaluation_path = _safe_artifact_path(ROOT, report["evaluation_file"], model_path)
    try:
        evaluation = json.loads(evaluation_path.read_text(encoding="utf-8"))
        reproducibility = json.loads((model_path / "reproducibility_check.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError("model_report_evidence_unreadable") from error
    if evaluation != report.get("evaluation"):
        raise ValueError("model_report_evaluation_mismatch")
    if reproducibility != report.get("artifact_reproducibility"):
        raise ValueError("model_report_reproducibility_mismatch")
    model_artifact = report.get("model_artifact")
    artifact_path = _safe_artifact_path(ROOT, model_artifact, model_path)
    if not artifact_path.is_file() or sha256_file(artifact_path) != report.get("model_sha256"):
        raise ValueError("model_primary_artifact_sha256_mismatch")
    report_sha256 = sha256_file(report_path)
    evaluation_sha256 = sha256_file(evaluation_path)
    integrity_path = model_path / "orchestrator_integrity.json"
    integrity_sha256 = None
    if require_integrity and not integrity_path.is_file():
        raise ValueError("model_orchestrator_integrity_missing")
    if integrity_path.is_file():
        try:
            integrity_record = json.loads(integrity_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise ValueError("model_orchestrator_integrity_unreadable") from error
        expected_integrity = {
            "model_run_id": model_path.name,
            "gold_run_id": gold_run_id,
            "model_report_sha256": report_sha256,
            "evaluation_sha256": evaluation_sha256,
            "model_sha256": report["model_sha256"],
        }
        if any(integrity_record.get(key) != value for key, value in expected_integrity.items()):
            raise ValueError("model_orchestrator_integrity_mismatch")
        if not isinstance(integrity_record.get("refresh_run_id"), str):
            raise ValueError("model_orchestrator_refresh_run_id_missing")
        integrity_sha256 = sha256_file(integrity_path)
    return {**verified, "model_sha256": report["model_sha256"],
            "report_sha256": report_sha256, "evaluation_sha256": evaluation_sha256,
            "orchestrator_integrity_sha256": integrity_sha256}


def verify_gold_quality_consistency(manifest: dict[str, Any], quality: dict[str, Any]) -> None:
    manifest_quality = manifest.get("quality")
    if not isinstance(manifest_quality, dict):
        raise ValueError("gold_manifest_quality_missing")
    fields = ("expected_grid_day_rows", "actual_grid_day_rows", "duplicate_grid_day_keys",
              "positive_rows", "weak_negative_rows", "unknown_label_rows",
              "target_source_api_coverage_fraction", "core_feature_completeness",
              "label_settlement_maturity_verified", "operational_asof_eligible_rows",
              "row_availability_provenance_coverage")
    mismatches = [key for key in fields if manifest_quality.get(key) != quality.get(key)]
    if mismatches:
        raise ValueError(f"gold_manifest_quality_mismatch_{','.join(mismatches)}")
    for key in ("operational_asof_gate", "g3_gold_gate"):
        if manifest.get("progress_assessment", {}).get(key) != quality.get("progress_assessment", {}).get(key):
            raise ValueError(f"gold_manifest_progress_mismatch_{key}")


OPERATIONAL_SOURCE_FIELDS = {
    "weather": ("weather_available_at_utc", "weather_vintage_id"),
    "forest": ("forest_available_at_utc", "forest_vintage_id"),
    "terrain": ("terrain_available_at_utc", "terrain_vintage_id"),
    "fire_history": ("fire_history_available_at_utc", "fire_history_vintage_id"),
    "label": ("label_available_at_utc", "label_vintage_id"),
}


def verify_operational_source_vintages(run_path: Path, manifest: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    try:
        source_manifest = json.loads((run_path / "source_manifest.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ["operational_source_manifest_unreadable"], {}
    records = manifest.get("operational_source_vintages")
    source_records = source_manifest.get("operational_source_vintages")
    if not isinstance(records, dict) or not isinstance(source_records, dict) or records != source_records:
        return ["operational_source_vintage_manifest_mismatch"], {}
    if source_manifest.get("run_id") != run_path.name or manifest.get("run_id") != run_path.name:
        return ["operational_source_manifest_run_id_mismatch"], {}

    source_files: set[tuple[str, str, str]] = set()
    source_groups = source_manifest.get("sources")
    if isinstance(source_groups, list):
        for group in source_groups:
            if not isinstance(group, dict) or not isinstance(group.get("files"), list):
                continue
            source_name = group.get("source")
            for item in group["files"]:
                if isinstance(item, dict):
                    name, digest = item.get("name"), item.get("sha256")
                    if isinstance(source_name, str) and isinstance(name, str) and isinstance(digest, str):
                        source_files.add((source_name, name.replace("\\", "/"), digest.casefold()))

    failures: list[str] = []
    for source_name in OPERATIONAL_SOURCE_FIELDS:
        record = records.get(source_name)
        if not isinstance(record, dict):
            failures.append(f"operational_{source_name}_vintage_record_missing")
            continue
        if not isinstance(record.get("vintage_id"), str) or not record["vintage_id"].strip():
            failures.append(f"operational_{source_name}_vintage_id_missing")
        if not isinstance(record.get("provider"), str) or not record["provider"].strip():
            failures.append(f"operational_{source_name}_provider_missing")
        elif (not isinstance(record.get("source_name"), str)
              or record["provider"].casefold() not in record["source_name"].casefold()):
            failures.append(f"operational_{source_name}_provider_source_mismatch")
        if record.get("asof_verified") is not True:
            failures.append(f"operational_{source_name}_asof_attestation_missing")
        if not _valid_utc_timestamp(record.get("published_at_utc")):
            failures.append(f"operational_{source_name}_published_at_missing")
        source_group = record.get("source_name")
        source_file = record.get("source_file")
        source_sha256 = record.get("source_sha256")
        if (not isinstance(source_group, str) or not isinstance(source_file, str)
                or not isinstance(source_sha256, str) or len(source_sha256) != 64):
            failures.append(f"operational_{source_name}_source_evidence_invalid")
            continue
        if (source_group, source_file.replace("\\", "/"), source_sha256.casefold()) not in source_files:
            failures.append(f"operational_{source_name}_source_evidence_not_in_manifest")
            continue
        try:
            evidence_path = _safe_artifact_path(ROOT, source_file, ROOT / "data" / "wildfire_risk")
            if not evidence_path.is_file() or sha256_file(evidence_path) != source_sha256.casefold():
                failures.append(f"operational_{source_name}_source_evidence_hash_mismatch")
        except (OSError, ValueError):
            failures.append(f"operational_{source_name}_source_evidence_path_invalid")

    weather_source = manifest.get("weather_source", {})
    label_source = manifest.get("label_source", {})
    if isinstance(records.get("weather"), dict) and weather_source.get("vintage_id") != records["weather"].get("vintage_id"):
        failures.append("weather_source_vintage_id_mismatch")
    if isinstance(records.get("label"), dict) and label_source.get("vintage_id") != records["label"].get("vintage_id"):
        failures.append("label_source_vintage_id_mismatch")
    return failures, records


def verify_operational_row_evidence(run_path: Path, manifest: dict[str, Any],
                                   vintages: dict[str, Any]) -> list[str]:
    try:
        import pyarrow.parquet as parquet
    except ImportError:
        return ["operational_parquet_reader_unavailable"]

    features_root = run_path / "gold" / "grid_daily_features"
    labels_root = run_path / "gold" / "grid_daily_labels"
    failures: list[str] = []
    feature_total = 0
    label_total = 0
    target_hours = manifest.get("period", {}).get("target_horizon_hours")
    if not isinstance(target_hours, (int, float)) or target_hours <= 0:
        return ["target_horizon_missing_or_invalid"]
    for year in PARTITION_YEARS:
        feature_path = features_root / f"issue_year={year}" / "part-0.parquet"
        label_path = labels_root / f"issue_year={year}" / "part-0.parquet"
        try:
            feature_reader = parquet.ParquetFile(feature_path)
            label_reader = parquet.ParquetFile(label_path)
            feature_batches = feature_reader.iter_batches(batch_size=50_000, columns=[
                "grid_id", "issue_time_utc", "max_input_available_at_utc", "feature_asof_gate",
                "asof_compliant", "availability_provenance_status",
                "weather_available_at_utc", "weather_vintage_id",
                "forest_available_at_utc", "forest_vintage_id",
                "terrain_available_at_utc", "terrain_vintage_id",
                "fire_history_available_at_utc", "fire_history_vintage_id"])
            label_batches = label_reader.iter_batches(batch_size=50_000, columns=[
                "grid_id", "issue_time_utc", "target_start_utc", "target_end_utc",
                "label_available_at_utc", "label_availability_method", "label_settlement_status",
                "label_vintage_id"])
        except Exception:
            failures.append(f"operational_row_evidence_unreadable_{year}")
            continue
        if feature_reader.metadata.num_rows == 0 or label_reader.metadata.num_rows == 0:
            failures.append(f"operational_rows_empty_{year}")
            continue
        last_feature_key: tuple[str, pd.Timestamp] | None = None
        for feature_batch, label_batch in itertools.zip_longest(feature_batches, label_batches):
            if feature_batch is None or label_batch is None:
                failures.append(f"feature_label_row_count_mismatch_{year}")
                continue
            features = feature_batch.to_pandas()
            labels = label_batch.to_pandas()
            feature_total += len(features)
            label_total += len(labels)
            if features.empty or labels.empty:
                failures.append(f"operational_rows_empty_{year}")
                continue
            issue, issue_tz_valid = _strict_utc_series(features["issue_time_utc"])
            available, available_tz_valid = _strict_utc_series(features["max_input_available_at_utc"])
            if features["grid_id"].isna().any():
                failures.append(f"feature_grid_id_missing_{year}")
            elif issue.notna().all():
                feature_keys = list(zip(features["grid_id"].astype(str), issue))
                unordered = any(feature_keys[index] <= feature_keys[index - 1]
                                for index in range(1, len(feature_keys)))
                if last_feature_key is not None and feature_keys and feature_keys[0] <= last_feature_key:
                    unordered = True
                if unordered:
                    failures.append(f"feature_grid_day_keys_not_unique_and_ordered_{year}")
                if feature_keys:
                    last_feature_key = feature_keys[-1]
            if (issue.isna().any() or available.isna().any() or not issue_tz_valid.all()
                    or not available_tz_valid.all() or (available > issue).any()):
                failures.append(f"feature_available_at_after_issue_or_missing_{year}")
            if not issue.dt.year.eq(year).all():
                failures.append(f"feature_partition_issue_year_mismatch_{year}")
            if not features["asof_compliant"].fillna(False).eq(True).all():
                failures.append(f"feature_asof_rows_not_compliant_{year}")
            if not features["feature_asof_gate"].astype(str).str.casefold().eq("pass").all():
                failures.append(f"feature_asof_gate_not_pass_{year}")
            provenance = features["availability_provenance_status"].fillna("").astype(str).str.strip().str.casefold()
            if not provenance.eq("source_archive_verified").all():
                failures.append(f"feature_source_vintage_unverified_{year}")

            for source_name, (availability_field, vintage_field) in OPERATIONAL_SOURCE_FIELDS.items():
                if source_name == "label":
                    continue
                source_available, source_tz_valid = _strict_utc_series(features[availability_field])
                expected_vintage = vintages.get(source_name, {}).get("vintage_id")
                if (source_available.isna().any() or not source_tz_valid.all()
                        or (source_available > issue).any()):
                    failures.append(f"{source_name}_available_at_after_issue_or_missing_{year}")
                published_at = pd.Timestamp(vintages[source_name]["published_at_utc"])
                if (source_available < published_at).any():
                    failures.append(f"{source_name}_available_at_precedes_vintage_publication_{year}")
                row_vintages = features[vintage_field].fillna("").astype(str).str.strip()
                if not isinstance(expected_vintage, str) or not row_vintages.eq(expected_vintage).all():
                    failures.append(f"{source_name}_row_vintage_id_mismatch_{year}")

            label_issue, label_issue_tz_valid = _strict_utc_series(labels["issue_time_utc"])
            label_available, label_available_tz_valid = _strict_utc_series(labels["label_available_at_utc"])
            target_start, target_start_tz_valid = _strict_utc_series(labels["target_start_utc"])
            target_end, target_end_tz_valid = _strict_utc_series(labels["target_end_utc"])
            if (label_issue.isna().any() or label_available.isna().any() or not label_issue_tz_valid.all()
                    or not label_available_tz_valid.all() or not target_start_tz_valid.all()
                    or not target_end_tz_valid.all()):
                failures.append(f"label_available_at_missing_{year}")
            if not label_issue.dt.year.eq(year).all():
                failures.append(f"label_partition_issue_year_mismatch_{year}")
            elif ((target_start != label_issue).any()
                  or (target_end != label_issue + pd.to_timedelta(target_hours, unit="h")).any()):
                failures.append(f"label_target_interval_mismatch_{year}")
            elif (label_available < target_end).any():
                failures.append(f"label_available_before_target_window_end_{year}")
            if not labels["label_settlement_status"].fillna("").astype(str).eq(
                    "provider_verified_settled").all():
                failures.append(f"label_settlement_not_provider_verified_{year}")
            method = labels["label_availability_method"].fillna("").astype(str).str.strip()
            if not method.eq("provider_archived_publication_time").all():
                failures.append(f"label_source_vintage_unverified_{year}")
            expected_label_vintage = vintages.get("label", {}).get("vintage_id")
            label_published_at = pd.Timestamp(vintages["label"]["published_at_utc"])
            if (label_available < label_published_at).any():
                failures.append(f"label_available_at_precedes_vintage_publication_{year}")
            row_label_vintages = labels["label_vintage_id"].fillna("").astype(str).str.strip()
            if not isinstance(expected_label_vintage, str) or not row_label_vintages.eq(expected_label_vintage).all():
                failures.append(f"label_row_vintage_id_mismatch_{year}")
            if len(features) != len(labels):
                failures.append(f"feature_label_row_count_mismatch_{year}")
            elif (not issue.reset_index(drop=True).equals(label_issue.reset_index(drop=True))
                  or not features["grid_id"].reset_index(drop=True).equals(labels["grid_id"].reset_index(drop=True))):
                failures.append(f"feature_label_key_mismatch_{year}")
        if feature_reader.metadata.num_rows != label_reader.metadata.num_rows:
            failures.append(f"feature_label_row_count_mismatch_{year}")
    expected_rows = manifest.get("quality", {}).get("actual_grid_day_rows")
    if feature_total != expected_rows or label_total != expected_rows:
        failures.append("operational_row_count_does_not_match_gold_quality")
    return failures


def _strict_utc_series(values: pd.Series) -> tuple[pd.Series, pd.Series]:
    def has_timezone(value: Any) -> bool:
        try:
            if pd.isna(value):
                return False
            return pd.Timestamp(value).tzinfo is not None
        except (TypeError, ValueError):
            return False

    timezone_valid = values.map(has_timezone)
    parsed = pd.to_datetime(values, errors="coerce", utc=True)
    return parsed, timezone_valid


def _valid_utc_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0


def operational_gate_failures(manifest: dict[str, Any], quality: dict[str, Any],
                              run_path: Path | None = None) -> list[str]:
    total = quality.get("actual_grid_day_rows")
    progress = quality.get("progress_assessment", {})
    manifest_progress = manifest.get("progress_assessment", {})
    label_source = manifest.get("label_source", {})
    weather_source = manifest.get("weather_source", {})
    failures = []
    if not isinstance(total, int) or total <= 0:
        failures.append("row_count_invalid")
    if quality.get("operational_asof_eligible_rows") != total:
        failures.append("operational_asof_coverage_incomplete")
    if quality.get("label_settlement_maturity_verified") is not True:
        failures.append("label_maturity_unverified")
    if quality.get("row_availability_provenance_coverage") != 1.0:
        failures.append("row_availability_provenance_incomplete")
    if quality.get("duplicate_grid_day_keys") != 0:
        failures.append("duplicate_grid_day_keys_present")
    if progress.get("operational_asof_gate") != "pass":
        failures.append("quality_operational_asof_gate_not_pass")
    if manifest_progress.get("operational_asof_gate") != "pass":
        failures.append("manifest_operational_asof_gate_not_pass")
    if weather_source.get("operational_usable") is not True:
        failures.append("weather_source_not_operational")
    if weather_source.get("asof_compliant") is not True:
        failures.append("weather_source_asof_not_compliant")
    if not isinstance(weather_source.get("vintage_id"), str) or not weather_source["vintage_id"].strip():
        failures.append("weather_source_vintage_id_missing")
    if not isinstance(label_source.get("vintage_id"), str) or not label_source["vintage_id"].strip():
        failures.append("label_source_vintage_id_missing")
    exact_available_at = label_source.get("exact_available_at")
    if not _valid_utc_timestamp(exact_available_at):
        failures.append("exact_label_availability_not_archived")
    if failures:
        return failures
    if run_path is None:
        failures.append("operational_row_evidence_not_verified")
    else:
        vintage_failures, vintages = verify_operational_source_vintages(run_path, manifest)
        failures.extend(vintage_failures)
        label_vintage = vintages.get("label", {})
        if label_source.get("exact_available_at") != label_vintage.get("published_at_utc"):
            failures.append("label_source_exact_available_at_vintage_mismatch")
        if not failures:
            failures.extend(verify_operational_row_evidence(run_path, manifest, vintages))
    return failures


def resume_plan(refresh_id: str) -> tuple[str | None, str | None, str]:
    resume_dir = (REFRESH_ROOT / refresh_id).resolve()
    if not resume_dir.is_relative_to(REFRESH_ROOT.resolve()):
        raise ValueError("resume_path_outside_refresh_root")
    state_path = resume_dir / "run.json"
    if not state_path.is_file():
        raise FileNotFoundError("resume_refresh_manifest_not_found")
    previous = json.loads(state_path.read_text(encoding="utf-8"))
    previous_status = previous.get("status")
    if previous_status not in {"failed", "running"}:
        raise ValueError("resume_requires_failed_or_interrupted_refresh_run")
    stages = previous.get("stages", [])
    if previous_status == "running" and refresh_lock_is_held():
        raise RuntimeError("resume_refresh_still_running")
    builder_stages = [stage for stage in stages if isinstance(stage, dict)
                      and stage.get("name") == "fetch_and_build_gold"
                      and stage.get("status") == "running"] if isinstance(stages, list) else []
    for stage in builder_stages:
        builder_pid = previous.get("builder_pid", stage.get("builder_pid"))
        if not isinstance(builder_pid, int) or builder_pid <= 0:
            raise RuntimeError("resume_gold_builder_pid_missing")
        if _pid_is_alive(builder_pid):
            raise RuntimeError(f"resume_gold_builder_still_running_pid={builder_pid}")
    gold_id = previous.get("gold_run_id")
    if not gold_id and isinstance(stages, list):
        for stage in reversed(stages):
            if isinstance(stage, dict) and stage.get("name") == "fetch_and_build_gold":
                gold_id = stage.get("run_id")
                break
    if not isinstance(gold_id, str) or not gold_id:
        return None, None, "retry_collection"
    safe_id(gold_id, "resume_gold_run_id")
    gold_path = (ROOT / "data" / "wildfire_risk" / gold_id).resolve()
    if not gold_path.is_relative_to((ROOT / "data" / "wildfire_risk").resolve()) or not gold_path.is_dir():
        return None, None, "retry_collection"
    manifest_path = gold_path / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        quality = json.loads((gold_path / "quality_report.json").read_text(encoding="utf-8"))
        if manifest.get("status") == "complete":
            integrity = verify_gold_outputs(gold_path, manifest)
            verify_gold_quality_consistency(manifest, quality)
            recorded_manifest_hashes = [stage.get("manifest_sha256") for stage in stages
                                        if isinstance(stage, dict) and stage.get("name") == "quality_gate"
                                        and stage.get("manifest_sha256")]
            if (recorded_manifest_hashes
                    and recorded_manifest_hashes[-1] == integrity["manifest_sha256"]):
                return gold_id, None, "reuse_verified_completed_gold"
    except (OSError, json.JSONDecodeError, ValueError):
        pass
    return None, gold_id, "rebuild_with_verified_source_cache"


def dry_run_execute_command(args: argparse.Namespace, refresh_id: str,
                            models: list[str], resume_strategy: str | None) -> str:
    """Return a Windows command that executes the exact displayed dry-run plan."""
    command = [sys.executable, str(ROOT / "refresh_wildfire_risk.py"), "--execute",
               "--run-id", refresh_id]
    options = (
        ("--gold-run-id", getattr(args, "gold_run_id", None)),
        ("--reuse-source-run-id", (safe_source_run_ids(args.reuse_source_run_id)
                                   if getattr(args, "reuse_source_run_id", None) else None)),
        ("--resume-from-refresh-run-id", getattr(args, "resume_from_refresh_run_id", None)),
        ("--model-run-id", getattr(args, "model_run_id", None)),
        ("--models", ",".join(models)),
        ("--n-jobs", args.n_jobs),
        ("--seed", args.seed),
        ("--bootstrap-replicates", getattr(args, "bootstrap_replicates", 100)),
    )
    for flag, value in options:
        if value is not None:
            command.extend([flag, str(value)])
    if getattr(args, "offline_only", False):
        command.append("--offline-only")
    if getattr(args, "resume_from_refresh_run_id", None) and resume_strategy:
        command.extend(["--expect-resume-strategy", resume_strategy])
    if args.skip_spatial_holdout:
        command.append("--skip-spatial-holdout")
    if args.operational:
        command.append("--operational")
    return subprocess.list2cmdline(command)


class RunLock:
    def __enter__(self):
        LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
        self.fd = os.open(LOCK_PATH, os.O_CREAT | os.O_RDWR)
        try:
            _lock_file(self.fd)
        except OSError as error:
            os.close(self.fd)
            raise RuntimeError(f"refresh_already_running_lock={LOCK_PATH}") from error
        os.ftruncate(self.fd, 0)
        os.lseek(self.fd, 0, os.SEEK_SET)
        os.write(self.fd, (f"status=running\npid={os.getpid()}\n"
                           f"started_utc={datetime.now(UTC).isoformat()}\n").encode())
        os.fsync(self.fd)
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            os.ftruncate(self.fd, 0)
            os.lseek(self.fd, 0, os.SEEK_SET)
            os.write(self.fd, (f"status=released\npid={os.getpid()}\n"
                               f"ended_utc={datetime.now(UTC).isoformat()}\n").encode())
            os.fsync(self.fd)
        finally:
            try:
                _unlock_file(self.fd)
            finally:
                os.close(self.fd)


def run(args: argparse.Namespace) -> Path | None:
    refresh_id = args.run_id or f"refresh_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    safe_id(refresh_id, "refresh_run_id")
    gold_run_id = safe_id(args.gold_run_id, "gold_run_id") if args.gold_run_id else None
    reuse_id = safe_source_run_ids(args.reuse_source_run_id) if args.reuse_source_run_id else None
    resume_id = safe_id(getattr(args, "resume_from_refresh_run_id", None),
                        "resume_from_refresh_run_id") if getattr(args, "resume_from_refresh_run_id", None) else None
    model_run_id = safe_model_run_id(args.model_run_id) if args.model_run_id else None
    if resume_id and (gold_run_id or reuse_id):
        raise ValueError("resume_cannot_be_combined_with_gold_or_source_run_id")
    resume_strategy = None
    if resume_id:
        gold_run_id, reuse_id, resume_strategy = resume_plan(resume_id)
    offline_only = bool(getattr(args, "offline_only", False))
    if offline_only and not (gold_run_id or reuse_id):
        raise ValueError("offline_only_requires_existing_gold_or_verified_source_cache")
    expected_resume_strategy = getattr(args, "expect_resume_strategy", None)
    if expected_resume_strategy is not None:
        if not resume_id:
            raise ValueError("expected_resume_strategy_requires_resume_run_id")
        if expected_resume_strategy != resume_strategy:
            raise ValueError("resume_strategy_changed_since_dry_run")
    models = [part.strip().lower() for part in args.models.split(",") if part.strip()]
    if not models or any(model not in {"lr", "rf", "xgb"} for model in models):
        raise ValueError("models_must_be_lr_rf_and_or_xgb")
    run_dir = REFRESH_ROOT / refresh_id
    if run_dir.exists():
        raise FileExistsError(f"refresh_run_already_exists_{refresh_id}")

    if not args.execute:
        key_configured = bool(dotenv_values(ROOT / ".env").get("FIRMS_MAP_KEY"))
        if gold_run_id:
            actions = ["use existing immutable Gold run",
                       "validate quality and output SHA-256 gates"]
        elif reuse_id:
            actions = [(
                           "reuse only verified cached Bronze/Silver sources; abort on any cache miss with network disabled"
                           if offline_only else
                           "reuse verified cached Bronze/Silver sources where fingerprints/checksums match; fetch missing sources"
                       ),
                       "build a new retrospective Gold run for fixed issue dates 2022-01-01..2025-12-31",
                       "validate completeness, coverage, labels, feature quality and every Gold output SHA-256"]
        else:
            actions = ["fetch FIRMS, WorldCover, ERA5 and terrain through wildfire_risk_gold.py",
                       "build a new retrospective Gold run for fixed issue dates 2022-01-01..2025-12-31",
                       "validate completeness, coverage, labels, feature quality and every Gold output SHA-256"]
        actions.extend([
            f"train/calibrate/compare selected candidates {', '.join(models)} using chronological blocks",
            "verify model report lineage, artifact SHA-256 inventory and primary model hash",
            ("evaluate untouched 2025 test; skip spatial-block holdout as requested"
             if args.skip_spatial_holdout
             else "evaluate untouched 2025 test plus 20% spatial-block holdout"),
        ])
        if resume_id:
            actions.insert(
                0,
                f"revalidate resume hashes/state and abort before writes if strategy is no longer {resume_strategy}",
            )
        plan = {
            "status": "dry_run",
            "refresh_run_id": refresh_id,
            "project_root": str(ROOT),
            "output_root": str(ROOT / "data"),
            "actions": actions,
            "source_key_present_in_dotenv": key_configured if not gold_run_id else None,
            "reuse_source_run_id": reuse_id,
            "resume_from_refresh_run_id": resume_id,
            "resume_strategy": resume_strategy,
            "resume_strategy_guard": resume_strategy if resume_id else None,
            "gold_run_id": gold_run_id,
            "models": models,
            "n_jobs": args.n_jobs,
            "retrospective_only": True,
            "offline_only": offline_only,
            "network_disabled": offline_only or bool(gold_run_id),
            "network_or_data_writes_performed": False,
            "execute_command": dry_run_execute_command(args, refresh_id, models, resume_strategy),
        }
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return None

    with RunLock():
        run_dir.mkdir(parents=True, exist_ok=False)
        state = {
            "refresh_run_id": refresh_id,
            "gold_run_id": gold_run_id,
            "created_at_utc": datetime.now(UTC).isoformat(),
            "status": "running",
            "current_stage": "starting",
            "retrospective_only": True,
            "offline_only": offline_only,
            "output_root": str(ROOT / "data"),
            "resume_from_refresh_run_id": resume_id,
            "resume_strategy": resume_strategy,
            "reuse_source_run_id": reuse_id,
            "stages": [],
        }
        state_path = run_dir / "run.json"
        save_json(state_path, state)
        try:
            if not gold_run_id:
                source_env = dotenv_values(ROOT / ".env")
                if not source_env.get("FIRMS_MAP_KEY") and not (offline_only and reuse_id):
                    raise RuntimeError("FIRMS_MAP_KEY_missing_from_dotenv; no source request made")
                gold_run_id = f"risk_2022_2025_{refresh_id.removeprefix('refresh_')}"
                gold_run_id = safe_id(gold_run_id, "generated_gold_run_id")
                state["gold_run_id"] = gold_run_id
                command = [sys.executable, str(ROOT / "wildfire_risk_gold.py"),
                           "--run-id", gold_run_id]
                if reuse_id:
                    command.extend(["--reuse-source-run-id", reuse_id])
                if offline_only:
                    command.append("--offline-only")
                state["current_stage"] = "fetch_and_build_gold"
                state["stages"].append({"name": "fetch_and_build_gold", "status": "running",
                                         "started_at_utc": datetime.now(UTC).isoformat(),
                                         "run_id": gold_run_id})
                save_json(state_path, state)
                print(f"[refresh] Building Gold run {gold_run_id}; outputs stay under {ROOT / 'data'}",
                      flush=True)
                builder = subprocess.Popen(command, cwd=ROOT)
                state["builder_pid"] = builder.pid
                state["stages"][-1]["builder_pid"] = builder.pid
                save_json(state_path, state)
                return_code = builder.wait()
                state.pop("builder_pid", None)
                state["stages"][-1].update({"status": "complete" if return_code == 0 else "failed",
                                            "finished_at_utc": datetime.now(UTC).isoformat(),
                                            "return_code": return_code})
                if return_code != 0:
                    raise RuntimeError(f"gold_builder_failed_return_code_{return_code}")
            else:
                state["stages"].append({"name": "use_existing_gold", "status": "complete",
                                         "run_id": gold_run_id})

            state["current_stage"] = "quality_gate"
            save_json(state_path, state)
            run_path, manifest, quality, _ = validate_gold_run(gold_run_id)
            verify_gold_quality_consistency(manifest, quality)
            gold_integrity = verify_gold_outputs(run_path, manifest)
            state["gold_run_id"] = gold_run_id
            state["stages"].append({"name": "quality_gate", "status": "complete",
                                    "quality_report": str((run_path / "quality_report.json").relative_to(ROOT)),
                                    "manifest_sha256": gold_integrity["manifest_sha256"],
                                    "verified_output_files": gold_integrity["verified_files"],
                                    "verified_output_bytes": gold_integrity["verified_bytes"],
                                    "grid_day_rows": quality.get("actual_grid_day_rows"),
                                    "positive_rows": quality.get("positive_rows"),
                                    "operational_asof_eligible_rows": quality.get("operational_asof_eligible_rows"),
                                    "operational_asof_gate": quality.get("progress_assessment", {}).get(
                                        "operational_asof_gate", "unverified")})
            if args.operational:
                failures = operational_gate_failures(manifest, quality, run_path)
                if failures:
                    raise RuntimeError("operational_gate_failed_no_model_training_or_publication_reasons="
                                       + ",".join(failures))
            else:
                state["warnings"] = [
                    "Retrospective mode only: current Gold uses ERA5 reanalysis and source availability vintages are not archived.",
                    "FIRMS no-detection labels are weak proxies; label settlement maturity is estimated, not provider-verified.",
                    "This run will not publish live forecasts or promote a production model.",
                ]
            state["current_stage"] = "train_and_evaluate"
            state["stages"].append({"name": "train_and_evaluate", "status": "running",
                                    "started_at_utc": datetime.now(UTC).isoformat(),
                                    "models": models})
            save_json(state_path, state)
            print(f"[refresh] Training from Gold run {gold_run_id}", flush=True)
            model_dir = train(gold_run_id, models=models, output_run_id=model_run_id,
                              seed=args.seed, n_jobs=args.n_jobs,
                              bootstrap_replicates=getattr(args, "bootstrap_replicates", 100),
                              include_spatial_holdout=not args.skip_spatial_holdout)
            model_report = json.loads((model_dir / "report.json").read_text(encoding="utf-8"))
            model_integrity = verify_model_outputs(model_dir, model_report, gold_run_id)
            save_json(model_dir / "orchestrator_integrity.json", {
                "schema_version": 1,
                "refresh_run_id": refresh_id,
                "model_run_id": model_dir.name,
                "gold_run_id": gold_run_id,
                "model_report_sha256": model_integrity["report_sha256"],
                "evaluation_sha256": model_integrity["evaluation_sha256"],
                "model_sha256": model_integrity["model_sha256"],
            })
            model_integrity = verify_model_outputs(model_dir, model_report, gold_run_id,
                                                   require_integrity=True)
            state["stages"][-1].update({"status": "complete",
                                       "finished_at_utc": datetime.now(UTC).isoformat(),
                                       "model_run_id": model_dir.name,
                                        "verified_artifact_files": model_integrity["verified_files"],
                                        "verified_artifact_bytes": model_integrity["verified_bytes"],
                                        "model_sha256": model_integrity["model_sha256"],
                                        "model_report_sha256": model_integrity["report_sha256"],
                                        "evaluation_sha256": model_integrity["evaluation_sha256"],
                                        "orchestrator_integrity_sha256": model_integrity[
                                            "orchestrator_integrity_sha256"],
                                       "selected_model": (model_report["algorithm"].get(
                                           "selected_by_validation_average_precision")
                                           or model_report["algorithm"].get(
                                               "selected_by_validation_brier")),
                                       "report": str((model_dir / "report.json").relative_to(ROOT))})
            state["model_run_id"] = model_dir.name
            state["status"] = "complete"
            state["current_stage"] = "complete"
            state["finished_at_utc"] = datetime.now(UTC).isoformat()
            save_json(state_path, state)
            print(json.dumps({"status": "complete", "refresh_run_id": refresh_id,
                              "gold_run_id": gold_run_id, "model_run_id": model_dir.name,
                              "retrospective_only": True, "run_manifest": str(state_path)},
                             ensure_ascii=False), flush=True)
            return run_dir
        except Exception as error:
            state["status"] = "failed"
            state["failed_at_utc"] = datetime.now(UTC).isoformat()
            state["error"] = f"{type(error).__name__}: {error}"
            save_json(state_path, state)
            raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true",
                        help="perform source requests and/or training; default is no-write dry run")
    parser.add_argument("--gold-run-id", help="train from an existing local Gold run (no fetch)")
    parser.add_argument("--reuse-source-run-id",
                        help="comma-separated prior run IDs whose verified Bronze/Silver sources may be reused")
    parser.add_argument("--offline-only", action="store_true",
                        help="disable all network requests; cache misses stop the run")
    parser.add_argument("--resume-from-refresh-run-id",
                        help="retry a failed orchestration run using its complete Gold output or prior source cache")
    parser.add_argument("--expect-resume-strategy",
                        choices=("reuse_verified_completed_gold", "rebuild_with_verified_source_cache",
                                 "retry_collection"),
                        help=argparse.SUPPRESS)
    parser.add_argument("--run-id", help="unique orchestration run id")
    parser.add_argument("--model-run-id", help="unique model output id")
    parser.add_argument("--models", default="lr,rf,xgb",
                        help="comma-separated lr,rf,xgb candidates")
    parser.add_argument("--n-jobs", type=int, help="worker count, default up to 8 CPUs")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bootstrap-replicates", type=int, default=100,
                        help="paired ISO-week bootstrap repetitions for test-vs-baseline intervals")
    parser.add_argument("--skip-spatial-holdout", action="store_true")
    parser.add_argument("--operational", action="store_true",
                        help="require point-in-time source and verified maturity gates; current Gold is expected to fail")
    args = parser.parse_args()
    try:
        run(args)
        return 0
    except Exception as error:
        print(f"FAIL wildfire-risk refresh: {type(error).__name__}: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
