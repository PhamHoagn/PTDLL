"""Read-only readiness preflight for a future prospective wildfire trainer.

This planner verifies local source/candidate/outcome/evidence lineage and feature
contract versions. It never settles labels, infers negatives, writes artifacts,
contacts providers, or invokes a trainer.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import archive_operational_vintages as vintage_collector
import build_operational_candidate as candidate_builder
import build_operational_observation_evidence as observation_evidence
import wildfire_operational_pipeline as pipeline
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    FEATURE_CONTRACT_ID,
    FEATURE_CONTRACT_SHA256,
    FEATURE_CONTRACT_VERSION,
    LABEL_CONTRACT_ID,
    LABEL_CONTRACT_SHA256,
    PREDICTOR_COLUMNS,
    candidate_matches_contract,
)


ROOT = Path(__file__).resolve().parent
DATA_ROOT = ROOT / "data" / "wildfire_refresh"
CANDIDATE_ROOT = candidate_builder.CANDIDATE_ROOT
EVIDENCE_ROOT = observation_evidence.EVIDENCE_ROOT
MAX_DIRECTORY_ENTRIES = 5_000
MAX_CANDIDATE_VINTAGES = 100
MAX_MANIFEST_BYTES = 512 * 1024
MAX_SOURCE_WEATHER_BYTES = 64 * 1024 * 1024
MAX_SOURCE_WEATHER_ROWS = 1_000_000
RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")


def _confined_root(path: Path) -> Path | None:
    try:
        root = ROOT.resolve()
        resolved = path.resolve()
    except (OSError, RuntimeError):
        return None
    if not resolved.is_relative_to(root) or resolved == root or not resolved.is_dir():
        return None
    return resolved


def _read_json(path: Path, confined_root: Path) -> dict[str, Any] | None:
    try:
        resolved = path.resolve()
        root = confined_root.resolve()
        if (not resolved.is_relative_to(root) or resolved == root
                or not resolved.is_file()
                or resolved.stat().st_size > MAX_MANIFEST_BYTES):
            return None
        value = json.loads(resolved.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else None
    except (OSError, RuntimeError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _source_archive_status_summary() -> tuple[dict[str, int], dict[str, int | bool]]:
    stats: dict[str, int | bool] = {
        "directory_entries_scanned": 0,
        "scan_limit_reached": False,
    }
    root = _confined_root(vintage_collector.ARCHIVE_ROOT)
    if root is None:
        return {}, stats
    directories: list[tuple[str, Path, float]] = []
    try:
        with os.scandir(root) as entries:
            for index, entry in enumerate(entries):
                if index >= MAX_DIRECTORY_ENTRIES:
                    stats["scan_limit_reached"] = True
                    break
                stats["directory_entries_scanned"] = int(
                    stats["directory_entries_scanned"]
                ) + 1
                try:
                    path = Path(entry.path)
                    resolved = path.resolve()
                    if (not RUN_ID_RE.fullmatch(path.name)
                            or not resolved.is_relative_to(root)
                            or resolved == root or not resolved.is_dir()):
                        continue
                    directories.append((path.name, resolved, resolved.stat().st_mtime))
                except (OSError, RuntimeError):
                    continue
    except (OSError, RuntimeError):
        return {}, stats
    directories.sort(key=lambda item: item[2], reverse=True)
    if len(directories) > MAX_CANDIDATE_VINTAGES:
        stats["scan_limit_reached"] = True
    counts: dict[str, int] = {}
    for archive_id, directory, _mtime in directories[:MAX_CANDIDATE_VINTAGES]:
        manifest = _read_json(directory / "manifest.json", directory)
        claimed_status = manifest.get("status") if manifest is not None else None
        status = "unverified"
        if (manifest is not None
                and isinstance(manifest.get("schema_version"), int)
                and not isinstance(manifest.get("schema_version"), bool)
                and manifest.get("schema_version") in {1, 2}
                and manifest.get("archive_id") == archive_id
                and isinstance(claimed_status, str)
                and claimed_status in {"running", "complete", "failed"}):
            status = claimed_status
        counts[status] = counts.get(status, 0) + 1
    return counts, stats


def _candidate_directories(
    archive_ids: list[str] | None,
) -> tuple[list[tuple[str, Path]], dict[str, int | bool]]:
    stats: dict[str, int | bool] = {
        "directory_entries_scanned": 0,
        "scan_limit_reached": False,
    }
    root = _confined_root(CANDIDATE_ROOT)
    if root is None:
        return [], stats
    if archive_ids is not None:
        if (not isinstance(archive_ids, list) or len(archive_ids) > MAX_CANDIDATE_VINTAGES
                or any(not isinstance(value, str) or not RUN_ID_RE.fullmatch(value)
                       for value in archive_ids)
                or len(set(archive_ids)) != len(archive_ids)):
            raise ValueError("training_plan_archive_ids_invalid")
        rows = []
        for archive_id in archive_ids:
            candidate_dir = (root / archive_id).resolve()
            if candidate_dir.is_relative_to(root) and candidate_dir.is_dir():
                rows.append((archive_id, candidate_dir))
        return rows, stats

    rows: list[tuple[str, Path, float]] = []
    try:
        with os.scandir(root) as entries:
            for index, entry in enumerate(entries):
                if index >= MAX_DIRECTORY_ENTRIES:
                    stats["scan_limit_reached"] = True
                    break
                stats["directory_entries_scanned"] = int(
                    stats["directory_entries_scanned"]
                ) + 1
                try:
                    path = Path(entry.path)
                    resolved = path.resolve()
                    if (not RUN_ID_RE.fullmatch(path.name)
                            or not resolved.is_relative_to(root)
                            or resolved == root or not resolved.is_dir()):
                        continue
                    rows.append((path.name, resolved, resolved.stat().st_mtime))
                except (OSError, RuntimeError):
                    continue
    except (OSError, RuntimeError):
        return [], stats
    rows.sort(key=lambda item: item[2], reverse=True)
    if len(rows) > MAX_CANDIDATE_VINTAGES:
        stats["scan_limit_reached"] = True
    return [(archive_id, path) for archive_id, path, _mtime in rows[:MAX_CANDIDATE_VINTAGES]], stats


def _valid_target_window(manifest: dict[str, Any]) -> bool:
    target = manifest.get("target_window")
    if not isinstance(target, dict):
        return False
    try:
        issue = datetime.fromisoformat(str(manifest.get("issue_time_utc")).replace("Z", "+00:00"))
        start = datetime.fromisoformat(str(target.get("start_inclusive_utc")).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(target.get("end_exclusive_utc")).replace("Z", "+00:00"))
        return (
            issue.tzinfo is not None and start.tzinfo is not None and end.tzinfo is not None
            and issue.utcoffset() == timedelta(0)
            and start.utcoffset() == timedelta(0)
            and end.utcoffset() == timedelta(0)
            and issue == start and end - start == timedelta(hours=24)
            and target.get("horizon_hours") == 24
        )
    except (TypeError, ValueError, OverflowError):
        return False


def _explicit_utc_timestamp(value: Any) -> pd.Timestamp | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = pd.Timestamp(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return None
    return parsed.tz_convert("UTC")


def _candidate_artifact_matches_contract(
    candidate_dir: Path, manifest: dict[str, Any], archive_id: str,
) -> bool:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list):
        return False
    matches = [item for item in artifacts if isinstance(item, dict)
               and item.get("path") == "candidate.parquet"]
    if len(matches) != 1:
        return False
    artifact = matches[0]
    try:
        parquet_path = (candidate_dir / "candidate.parquet").resolve()
        if not parquet_path.is_relative_to(candidate_dir.resolve()) or not parquet_path.is_file():
            return False
        parquet_file = pq.ParquetFile(parquet_path)
        schema = parquet_file.schema_arrow
        required = {
            *PREDICTOR_COLUMNS,
            "grid_id", "issue_time_utc", "source_vintage_id",
            "target_start_utc", "target_end_exclusive_utc", "label_detection_any",
            "weather_available_at_utc",
        }
        if not required.issubset(set(schema.names)):
            return False
        for column in ("grid_id", "source_vintage_id"):
            if not pa.types.is_string(schema.field(column).type):
                return False
        for column in (
            "issue_time_utc", "target_start_utc", "target_end_exclusive_utc",
            "weather_available_at_utc",
        ):
            timestamp_type = schema.field(column).type
            if (not pa.types.is_timestamp(timestamp_type)
                    or timestamp_type.tz != "UTC"):
                return False
        for column in PREDICTOR_COLUMNS:
            if not str(schema.field(column).type) == "float":
                return False
            if schema.field(column).type.bit_width != 32:
                return False
        if (parquet_file.metadata.num_rows != manifest.get("row_count")
                or artifact.get("rows") != parquet_file.metadata.num_rows):
            return False
        frame = pd.read_parquet(parquet_path, columns=[
            *PREDICTOR_COLUMNS, "grid_id", "issue_time_utc", "source_vintage_id",
            "target_start_utc", "target_end_exclusive_utc", "label_detection_any",
            "weather_available_at_utc",
        ])
        if (frame["grid_id"].isna().any()
                or not frame["grid_id"].map(
                    lambda value: isinstance(value, str) and bool(value.strip())
                ).all()
                or frame["source_vintage_id"].isna().any()
                or not frame["source_vintage_id"].eq(archive_id).all()
                or manifest.get("candidate_id") != archive_id
                or manifest.get("source_vintage_id") != archive_id
                or frame.duplicated(["grid_id", "issue_time_utc", "source_vintage_id"]).any()):
            return False
        if frame[list(PREDICTOR_COLUMNS)].isna().any().any():
            return False
        if not all(
            pd.to_numeric(frame[column], errors="coerce").map(lambda value: pd.notna(value) and abs(value) != float("inf")).all()
            for column in PREDICTOR_COLUMNS
        ):
            return False
        issue = pd.to_datetime(frame["issue_time_utc"], utc=True, errors="coerce")
        start = pd.to_datetime(frame["target_start_utc"], utc=True, errors="coerce")
        end = pd.to_datetime(frame["target_end_exclusive_utc"], utc=True, errors="coerce")
        expected_issue = _explicit_utc_timestamp(manifest.get("issue_time_utc"))
        weather = manifest.get("weather")
        response_received_at = _explicit_utc_timestamp(
            weather.get("response_received_at_utc") if isinstance(weather, dict) else None
        )
        available = pd.to_datetime(
            frame["weather_available_at_utc"], utc=True, errors="coerce"
        )
        if (expected_issue is None or response_received_at is None
                or not isinstance(weather, dict)
                or weather.get("response_received_by_issue_time") is not True
                or weather.get("availability_semantics") != FEATURE_AVAILABILITY_SEMANTICS
                or issue.isna().any() or start.isna().any() or end.isna().any()
                or available.isna().any()
                or not issue.eq(expected_issue).all()
                or not start.eq(expected_issue).all()
                or not (end == issue + pd.Timedelta(24, unit="h")).all()
                or not available.eq(response_received_at).all()
                or not available.le(expected_issue).all()
                or frame["label_detection_any"].notna().any()):
            return False
        return True
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError,
            pa.ArrowException):
        return False


def _source_availability_matches_candidate(
    archive_id: str, candidate_manifest: dict[str, Any],
) -> bool:
    source_root = _confined_root(vintage_collector.ARCHIVE_ROOT)
    if source_root is None:
        return False
    try:
        source_dir = (source_root / archive_id).resolve()
        if (not source_dir.is_relative_to(source_root) or source_dir == source_root
                or not source_dir.is_dir()):
            return False
        source_manifest_path = source_dir / "manifest.json"
        source_manifest = _read_json(source_manifest_path, source_dir)
        if (source_manifest is None or source_manifest.get("schema_version") != 2
                or source_manifest.get("archive_id") != archive_id
                or source_manifest.get("status") != "complete"
                or source_manifest.get("training_ready") is not False
                or source_manifest.get("weather_input_locally_complete_and_received_by_issue_time") is not True):
            return False

        issue_time = _explicit_utc_timestamp(candidate_manifest.get("issue_time_utc"))
        source_issue_time = _explicit_utc_timestamp(source_manifest.get("issue_time_utc"))
        source_weather = source_manifest.get("weather")
        candidate_weather = candidate_manifest.get("weather")
        candidate_source = candidate_manifest.get("source_archive")
        if (issue_time is None or source_issue_time is None or issue_time != source_issue_time
                or not isinstance(source_weather, dict)
                or not isinstance(candidate_weather, dict)
                or not isinstance(candidate_source, dict)):
            return False

        received_at = _explicit_utc_timestamp(source_weather.get("response_received_at_utc"))
        candidate_received_at = _explicit_utc_timestamp(
            candidate_weather.get("response_received_at_utc")
        )
        if (received_at is None or candidate_received_at is None
                or received_at != candidate_received_at
                or received_at > issue_time
                or source_weather.get("weather_input_locally_complete_and_received_by_issue_time") is not True
                or source_weather.get("core_values_complete") is not True
                or not isinstance(source_weather.get("provider_publication_time_verified"), bool)
                or candidate_weather.get("provider_publication_time_verified")
                is not source_weather.get("provider_publication_time_verified")
                or candidate_source.get("archive_id") != archive_id
                or candidate_source.get("archive_manifest_sha256")
                != candidate_builder._sha256(source_manifest_path)
                or candidate_weather.get("response_received_by_issue_time") is not True
                or candidate_weather.get("availability_semantics") != FEATURE_AVAILABILITY_SEMANTICS):
            return False

        source_artifacts = source_manifest.get("artifacts")
        if not isinstance(source_artifacts, list):
            return False
        matches = [item for item in source_artifacts if isinstance(item, dict)
                   and item.get("path") == "silver/weather_hourly.parquet"]
        if len(matches) != 1:
            return False
        artifact = matches[0]
        weather_path = (source_dir / "silver" / "weather_hourly.parquet").resolve()
        if (not weather_path.is_relative_to(source_dir) or not weather_path.is_file()
                or weather_path.stat().st_size > MAX_SOURCE_WEATHER_BYTES
                or artifact.get("bytes") != weather_path.stat().st_size
                or not isinstance(artifact.get("sha256"), str)
                or candidate_source.get("weather_hourly_sha256") != artifact.get("sha256")
                or candidate_builder._sha256(weather_path) != artifact.get("sha256")):
            return False

        parquet_file = pq.ParquetFile(weather_path)
        if (parquet_file.metadata.num_rows <= 0
                or parquet_file.metadata.num_rows > MAX_SOURCE_WEATHER_ROWS):
            return False
        for column in ("issue_time_utc", "available_at_utc"):
            if column not in parquet_file.schema_arrow.names:
                return False
            timestamp_type = parquet_file.schema_arrow.field(column).type
            if (not pa.types.is_timestamp(timestamp_type)
                    or timestamp_type.tz != "UTC"):
                return False
        weather = pd.read_parquet(
            weather_path, columns=["issue_time_utc", "available_at_utc"]
        )
        row_issue = pd.to_datetime(weather["issue_time_utc"], utc=True, errors="coerce")
        row_received = pd.to_datetime(weather["available_at_utc"], utc=True, errors="coerce")
        return (
            not row_issue.isna().any()
            and not row_received.isna().any()
            and row_issue.eq(issue_time).all()
            and row_received.eq(received_at).all()
            and row_received.le(issue_time).all()
        )
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError,
            pa.ArrowException):
        return False


def _verified_evidence(archive_id: str, snapshot_id: str) -> dict[str, Any] | None:
    output_dir = observation_evidence._evidence_output_dir(archive_id, snapshot_id)
    try:
        resolved_output = output_dir.resolve()
        evidence_root = _confined_root(EVIDENCE_ROOT)
        if (evidence_root is None or not resolved_output.is_relative_to(evidence_root)
                or resolved_output == evidence_root or not resolved_output.is_dir()):
            return None
        inputs = observation_evidence._verified_inputs(archive_id, snapshot_id)
        return observation_evidence._verify_existing(inputs, resolved_output)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError):
        return None


def create_plan(archive_ids: list[str] | None = None) -> dict[str, Any]:
    """Verify local readiness evidence and report why prospective training is gated."""
    source_status_counts, source_scan_stats = _source_archive_status_summary()
    candidate_dirs, scan_stats = _candidate_directories(archive_ids)
    vintages: list[dict[str, Any]] = []
    invalid_candidates = 0
    outcome_snapshots_verified = 0
    evidence_snapshots_verified = 0
    positive_evidence_cells = 0
    cells_without_positive_evidence = 0
    unknown_candidate_rows = 0
    feature_contract_mismatches = 0

    for archive_id, candidate_dir in candidate_dirs:
        try:
            cycle = pipeline.inspect_cycle(archive_id)
        except (OSError, RuntimeError, ValueError, KeyError, TypeError):
            invalid_candidates += 1
            continue
        if (cycle.get("source_archive_integrity_verified") is not True
                or cycle.get("candidate_integrity_verified") is not True):
            invalid_candidates += 1
            continue
        manifest = _read_json(candidate_dir / "manifest.json", candidate_dir)
        if (manifest is None or not candidate_matches_contract(manifest)
                or not _valid_target_window(manifest)
                or not _candidate_artifact_matches_contract(candidate_dir, manifest, archive_id)
                or not _source_availability_matches_candidate(
                    archive_id, manifest
                )):
            feature_contract_mismatches += 1
            continue
        row_count = manifest.get("row_count")
        if (not isinstance(row_count, int) or isinstance(row_count, bool) or row_count <= 0):
            invalid_candidates += 1
            continue
        issue_time = manifest.get("issue_time_utc")
        weather = manifest.get("weather")
        collector_recorded_available = (
            isinstance(weather, dict)
            and weather.get("response_received_by_issue_time") is True
            and weather.get("availability_semantics") == FEATURE_AVAILABILITY_SEMANTICS
        )
        valid_outcomes = [
            item for item in cycle.get("outcome_snapshots", [])
            if isinstance(item, dict) and item.get("integrity_verified") is True
        ]
        outcome_snapshots_verified += len(valid_outcomes)
        vintage_evidence_cells = 0
        for outcome in valid_outcomes:
            snapshot_id = outcome.get("snapshot_id")
            if not isinstance(snapshot_id, str):
                continue
            evidence = _verified_evidence(archive_id, snapshot_id)
            if evidence is None:
                continue
            summary = evidence.get("summary")
            if not isinstance(summary, dict):
                continue
            evidence_snapshots_verified += 1
            positive = summary.get("cells_with_positive_evidence")
            unknown = summary.get("cells_without_positive_evidence")
            if isinstance(positive, int) and not isinstance(positive, bool) and positive >= 0:
                vintage_evidence_cells += positive
                positive_evidence_cells += positive
            if isinstance(unknown, int) and not isinstance(unknown, bool) and unknown >= 0:
                cells_without_positive_evidence += unknown
        vintages.append({
            "archive_id": archive_id,
            "issue_time_utc": issue_time,
            "candidate_rows": row_count,
            "outcome_snapshots_verified": len(valid_outcomes),
            "positive_evidence_cells": vintage_evidence_cells,
            "collector_recorded_available_by_issue_time": collector_recorded_available,
            "provider_publication_time_verified": False,
            "provider_publication_time_source_claim": weather.get(
                "provider_publication_time_verified"
            ) if isinstance(weather, dict) else None,
            "feature_contract_id": FEATURE_CONTRACT_ID,
        })
        unknown_candidate_rows += row_count

    # The current evidence writer deliberately never produces settled labels.
    settled_label_rows = 0
    positive_labels = 0
    negative_labels = 0
    label_maturity_verified = False
    negative_observability_verified = False
    # The dedicated settled-label trainer and its read-only preflight are now
    # registered by the pipeline coordinator. Label production remains absent.
    prospective_trainer_registered = True
    chronological_class_support_verified = False

    blockers: list[str] = []
    if not vintages:
        blockers.append("no_integrity_verified_candidate_vintages_with_current_feature_contract")
    if source_status_counts.get("failed", 0):
        blockers.append(f"failed_source_archives_present:{source_status_counts['failed']}")
    if len(vintages) < 4:
        blockers.append("insufficient_distinct_vintages_for_train_calibration_validation_test")
    if any(item["collector_recorded_available_by_issue_time"] is not True for item in vintages):
        blockers.append("forecast_not_verified_available_by_issue_time")
    if evidence_snapshots_verified == 0:
        blockers.append("no_hash_verified_positive_observation_evidence_snapshots")
    blockers.extend([
        "positive_observation_evidence_is_not_a_settled_binary_label_dataset",
        "prospective_settled_label_dataset_not_materialized",
        "trusted_maturity_and_per_cell_opportunity_proof_producer_not_implemented_or_pinned",
        "negative_labels_cannot_be_derived_from_empty_or_unmatched_observations",
        "chronological_split_class_support_and_evaluation_policy_not_established",
    ])
    if invalid_candidates:
        blockers.append(f"invalid_candidate_vintages_excluded:{invalid_candidates}")
    if feature_contract_mismatches:
        blockers.append(f"candidate_feature_contract_or_target_window_mismatch:{feature_contract_mismatches}")
    if scan_stats["scan_limit_reached"]:
        blockers.append("candidate_scan_limit_reached_results_are_bounded")

    return {
        "schema_version": 1,
        "status": "blocked",
        "training_ready": False,
        "trainer_invoked": False,
        "provider_requests_performed": False,
        "writes_performed": False,
        "feature_contract": {
            "contract_id": FEATURE_CONTRACT_ID,
            "schema_version": FEATURE_CONTRACT_VERSION,
            "sha256": FEATURE_CONTRACT_SHA256,
            "predictor_columns": list(PREDICTOR_COLUMNS),
        },
        "label_contract": {
            "contract_id": LABEL_CONTRACT_ID,
            "sha256": LABEL_CONTRACT_SHA256,
            "no_observation_semantics": "unknown_not_a_negative",
        },
        "scan": {
            **scan_stats,
            "source_directory_entries_scanned": source_scan_stats[
                "directory_entries_scanned"
            ],
            "source_scan_limit_reached": source_scan_stats["scan_limit_reached"],
            "candidate_directory_limit": MAX_CANDIDATE_VINTAGES,
            "directory_entry_limit": MAX_DIRECTORY_ENTRIES,
            "manifest_byte_limit": MAX_MANIFEST_BYTES,
        },
        "counts": {
            "source_archive_status_counts": source_status_counts,
            "candidate_vintages_scanned": len(candidate_dirs),
            "candidate_vintages_verified": len(vintages),
            "invalid_candidate_vintages": invalid_candidates,
            "feature_contract_mismatches": feature_contract_mismatches,
            "verified_outcome_snapshots": outcome_snapshots_verified,
            "verified_positive_evidence_snapshots": evidence_snapshots_verified,
            "positive_evidence_cells": positive_evidence_cells,
            "cells_without_positive_evidence": cells_without_positive_evidence,
            "settled_label_rows": settled_label_rows,
            "positive_labels": positive_labels,
            "negative_labels": negative_labels,
            "unknown_candidate_rows": unknown_candidate_rows,
        },
        "checks": {
            "label_maturity_verified": label_maturity_verified,
            "negative_observability_verified": negative_observability_verified,
            "prospective_trainer_registered": prospective_trainer_registered,
            "chronological_class_support_verified": chronological_class_support_verified,
        },
        "input_vintages": vintages,
        "blockers": blockers,
    }
