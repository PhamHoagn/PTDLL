"""Coordinate prospective wildfire capture and read-only training readiness.

Collect mode archives one point-in-time weather vintage and creates a separate,
unlabeled candidate after the source archive passes its readiness checks. Outcomes
mode is run later, after the target window ends. The training-plan command runs
only the prospective trainer's read-only preflight. The evidence stage may join
a verified outcome to a candidate, but records only positive-observation
evidence and never assigns positive or negative labels.

Examples::

    python wildfire_operational_pipeline.py collect --issue-time-utc 2026-11-03T00:00:00Z --run-time-utc 2026-11-02T18:00:00Z
    python wildfire_operational_pipeline.py collect --issue-time-utc 2026-11-03T00:00:00Z --run-time-utc 2026-11-02T18:00:00Z --execute
    python wildfire_operational_pipeline.py status --archive-id ARCHIVE_ID
    python wildfire_operational_pipeline.py outcomes --archive-id ARCHIVE_ID --execute
    python wildfire_operational_pipeline.py evidence --archive-id ARCHIVE_ID --snapshot-id SNAPSHOT_ID --execute
    python wildfire_operational_pipeline.py stage-local --input-dir data/local_inbox/run1 --stage-id run1 --source-kind weather_forecast --provider-claim "Open-Meteo" --product-claim "forecast"
    python wildfire_operational_pipeline.py inspect-staged --stage-id run1
    python wildfire_operational_pipeline.py reference-inventory --manifest <local_bronze_manifest.json>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# This CLI is used for read-only preflights as well as explicit execute paths.
# Keep Python import caches from becoming repository writes during either mode.
sys.dont_write_bytecode = True

import archive_operational_outcomes as outcome_archiver
import archive_operational_vintages as vintage_collector
import build_operational_candidate as candidate_builder
import build_operational_observation_evidence as observation_evidence
import import_local_firms_observation_inventory as reference_inventory
import stage_local_wildfire_artifacts as local_stager
import wildfire_operational_scoring as scoring_preflight
import wildfire_combined_v2_plan as combined_v2_preflight
import wildfire_combined_v2_candidates as combined_v2_candidates
import wildfire_combined_v2_sources as combined_v2_sources
import wildfire_combined_v3_training_plan as combined_v3_training_preflight
from wildfire_prospective_contracts import candidate_matches_contract


ROOT = Path(__file__).resolve().parent
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
SHA256 = re.compile(r"[a-fA-F0-9]{64}\Z")
UTC = timezone.utc


class PipelineExecutionError(RuntimeError):
    """Carry an honest side-effect uncertainty flag through the CLI error path."""

    def __init__(self, message: str, *, side_effects_may_have_occurred: bool = False):
        super().__init__(message)
        self.side_effects_may_have_occurred = side_effects_may_have_occurred


def _safe_id(value: Any) -> str:
    if not isinstance(value, str) or not SAFE_ID.fullmatch(value):
        raise ValueError("archive_id_invalid")
    return value


def _inside(root: Path, child: Path, code: str) -> Path:
    resolved_root = root.resolve()
    resolved_child = child.resolve()
    if not resolved_child.is_relative_to(resolved_root) or resolved_child == resolved_root:
        raise ValueError(code)
    return resolved_child


def _read_json(path: Path, code: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _verify_artifacts(manifest: dict[str, Any], base: Path, allowed_root: Path) -> bool:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        return False
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            return False
        relative_path = artifact.get("path")
        expected_sha = artifact.get("sha256")
        if not isinstance(relative_path, str) or not isinstance(expected_sha, str):
            return False
        path = _inside(allowed_root, base / relative_path, "pipeline_artifact_path_invalid")
        expected_bytes = artifact.get("bytes")
        if (not path.is_file() or _sha256(path) != expected_sha
                or (isinstance(expected_bytes, int) and path.stat().st_size != expected_bytes)):
            return False
    return True


def _verify_pinned_file(record: Any, base: Path, allowed_root: Path) -> bool:
    if not isinstance(record, dict):
        return False
    relative_path = record.get("response_path")
    expected_sha = record.get("response_sha256")
    expected_bytes = record.get("response_bytes")
    if not isinstance(relative_path, str) or not isinstance(expected_sha, str):
        return False
    path = _inside(allowed_root, base / relative_path, "pipeline_pinned_file_path_invalid")
    if not path.is_file() or _sha256(path) != expected_sha:
        return False
    return not isinstance(expected_bytes, int) or path.stat().st_size == expected_bytes


def _verify_standard_processing_date_range(
    record: Any,
    source_vintage: Any,
    source_archive: Any,
    artifacts: Any,
    outcome_archive_root: Path,
) -> bool:
    if (not isinstance(record, dict) or not isinstance(source_vintage, dict)
            or not isinstance(source_archive, dict)):
        return False
    if not isinstance(artifacts, list):
        return False
    try:
        issue_time = datetime.fromisoformat(
            str(source_vintage.get("issue_time_utc")).replace("Z", "+00:00")
        )
        target_end = datetime.fromisoformat(
            str(source_vintage.get("target_end_exclusive_utc")).replace("Z", "+00:00")
        )
        if (issue_time.tzinfo is None or target_end.tzinfo is None
                or issue_time.utcoffset() != timedelta(0)
                or target_end.utcoffset() != timedelta(0)
                or target_end - issue_time != timedelta(hours=24)):
            return False
        archive_issue = datetime.fromisoformat(
            str(source_archive.get("issue_time_utc")).replace("Z", "+00:00")
        )
        archive_target_end = datetime.fromisoformat(
            str(source_archive.get("target_end_exclusive_utc")).replace("Z", "+00:00")
        )
        if issue_time != archive_issue or target_end != archive_target_end:
            return False

        sidecar_relative = record.get("manifest_path")
        sidecar_sha = record.get("manifest_sha256")
        if not isinstance(sidecar_relative, str) or not isinstance(sidecar_sha, str):
            return False
        check_root = outcome_archiver.AVAILABILITY_CHECK_ROOT.resolve()
        if not check_root.is_relative_to(ROOT.resolve()) or check_root == ROOT.resolve():
            return False
        sidecar_path = _inside(
            check_root,
            ROOT / sidecar_relative,
            "firms_availability_manifest_path_invalid",
        )
        if (sidecar_path.relative_to(ROOT).as_posix() != sidecar_relative
                or not sidecar_path.is_file() or _sha256(sidecar_path) != sidecar_sha):
            return False
        sidecar = _read_json(sidecar_path, "firms_availability_manifest_invalid")
        if (sidecar.get("status") != "complete"
                or sidecar.get("check_id") != record.get("check_id")
                or sidecar.get("product") != outcome_archiver.FIRMS_PRODUCT
                or sidecar.get("endpoint_template")
                != vintage_collector.FIRMS_AVAILABILITY_TEMPLATE
                or sidecar.get("observed_at_utc") != record.get("observed_at_utc")):
            return False

        sidecar_artifact = sidecar.get("artifact")
        if not isinstance(sidecar_artifact, dict):
            return False
        sidecar_artifact_path = (sidecar_path.parent / str(sidecar_artifact.get("path"))).resolve()
        if (not sidecar_artifact_path.is_relative_to(sidecar_path.parent)
                or sidecar_artifact_path == sidecar_path.parent
                or not sidecar_artifact_path.is_file()):
            return False
        if record.get("source_response_path") != sidecar_artifact_path.relative_to(ROOT).as_posix():
            return False
        sidecar_body = sidecar_artifact_path.read_bytes()
        response_relative = record.get("response_path")
        response_sha = record.get("response_sha256")
        response_bytes = record.get("response_bytes")
        if not isinstance(response_relative, str) or not isinstance(response_sha, str):
            return False
        snapshot_artifact_path = _inside(
            outcome_archive_root,
            ROOT / response_relative,
            "firms_availability_snapshot_artifact_path_invalid",
        )
        matching_artifacts = [
            item for item in artifacts if isinstance(item, dict)
            and item.get("path") == response_relative
            and item.get("sha256") == response_sha
            and item.get("bytes") == response_bytes
        ]
        if (len(matching_artifacts) != 1 or not snapshot_artifact_path.is_file()
                or _sha256(snapshot_artifact_path) != response_sha
                or snapshot_artifact_path.stat().st_size != response_bytes
                or _sha256(sidecar_artifact_path) != response_sha
                or sidecar_artifact.get("sha256") != response_sha
                or sidecar_artifact.get("bytes") != response_bytes
                or sidecar_body != snapshot_artifact_path.read_bytes()):
            return False
        datasets = vintage_collector.parse_availability(snapshot_artifact_path.read_bytes())
        if datasets != sidecar.get("datasets"):
            return False
        product_rows = [row for row in datasets if row.get("data_id") == outcome_archiver.FIRMS_PRODUCT]
        if len(product_rows) != 1:
            return False
        min_date = product_rows[0]["min_date"]
        max_date = product_rows[0]["max_date"]
        required_first = issue_time.date().isoformat()
        required_last = (target_end - timedelta(microseconds=1)).date().isoformat()
        return (
            bool(min_date and max_date)
            and min_date <= required_first
            and max_date >= required_last
            and record.get("date_range_covers_target") is True
            and record.get("product_min_date") == min_date
            and record.get("product_max_date") == max_date
            and record.get("required_first_date") == required_first
            and record.get("required_last_date") == required_last
        )
    except (OSError, ValueError, TypeError, KeyError, UnicodeError):
        return False


def _verify_gold_reference(reference: Any) -> bool:
    if not isinstance(reference, dict):
        return False
    gold_run_id = reference.get("gold_run_id")
    manifest_sha = reference.get("gold_manifest_sha256")
    grid_sha = reference.get("grid_sha256")
    points_sha = reference.get("weather_points_sha256")
    if (not isinstance(gold_run_id, str) or not SAFE_ID.fullmatch(gold_run_id)
            or not isinstance(manifest_sha, str) or not SHA256.fullmatch(manifest_sha)
            or not isinstance(grid_sha, str) or not SHA256.fullmatch(grid_sha)
            or not isinstance(points_sha, str) or not SHA256.fullmatch(points_sha)):
        return False
    expected_base = f"data/wildfire_risk/{gold_run_id}"
    grid_path_value = reference.get("grid_path")
    points_path_value = reference.get("weather_points_path")
    if (not isinstance(grid_path_value, str) or not isinstance(points_path_value, str)
            or grid_path_value.replace("\\", "/") != f"{expected_base}/gold/grid_5000m.parquet"
            or points_path_value.replace("\\", "/")
            != f"{expected_base}/silver/era5_daily.parquet"):
        return False
    try:
        data_root = ROOT / "data" / "wildfire_risk"
        gold_dir = _inside(data_root, data_root / gold_run_id, "pipeline_gold_run_path_invalid")
        manifest_path = _inside(gold_dir, gold_dir / "manifest.json", "pipeline_gold_manifest_path_invalid")
        if not manifest_path.is_file() or _sha256(manifest_path) != manifest_sha:
            return False
        manifest = _read_json(manifest_path, "pipeline_gold_manifest_invalid")
        if manifest.get("status") != "complete" or manifest.get("run_id") != gold_run_id:
            return False

        outputs = manifest.get("outputs")
        if not isinstance(outputs, list):
            return False

        def verify_output(path_key: str, sha_key: str, expected_sha: str) -> bool:
            relative_path = reference.get(path_key)
            if not isinstance(relative_path, str):
                return False
            path = _inside(
                gold_dir, ROOT / relative_path.replace("\\", "/"),
                "pipeline_gold_output_path_invalid",
            )
            if not path.is_file() or _sha256(path) != expected_sha:
                return False
            expected_name = path.relative_to(ROOT).as_posix().casefold()
            matches = [item for item in outputs if isinstance(item, dict)
                       and isinstance(item.get("name"), str)
                       and item["name"].replace("\\", "/").casefold() == expected_name]
            return (len(matches) == 1 and matches[0].get("sha256") == expected_sha
                    and matches[0].get("bytes") == path.stat().st_size
                    and reference.get(sha_key) == expected_sha)

        return (
            verify_output("grid_path", "grid_sha256", grid_sha)
            and verify_output("weather_points_path", "weather_points_sha256", points_sha)
        )
    except (OSError, TypeError, ValueError):
        return False


def inspect_cycle(archive_id: str) -> dict[str, Any]:
    """Read local manifests and verify referenced files; never writes or calls APIs."""
    archive_id = _safe_id(archive_id)
    archive_dir = _inside(
        vintage_collector.ARCHIVE_ROOT,
        vintage_collector.ARCHIVE_ROOT / archive_id,
        "operational_archive_path_invalid",
    )
    archive_manifest_path = _inside(
        archive_dir, archive_dir / "manifest.json", "operational_archive_manifest_path_invalid"
    )
    if not archive_manifest_path.is_file():
        raise FileNotFoundError("operational_archive_not_found")
    archive_manifest = _read_json(archive_manifest_path, "operational_archive_manifest_invalid")
    archive_manifest_sha256 = _sha256(archive_manifest_path)
    archive_gold_reference_value = archive_manifest.get("gold_reference")
    archive_gold_reference = (
        archive_gold_reference_value if isinstance(archive_gold_reference_value, dict) else {}
    )
    gold_reference_integrity_verified = _verify_gold_reference(archive_gold_reference_value)
    archive_valid = (
        archive_manifest.get("schema_version") == 2
        and archive_manifest.get("archive_id") == archive_id
        and archive_manifest.get("status") == "complete"
        and archive_manifest.get("training_ready") is False
        and gold_reference_integrity_verified
        and _verify_artifacts(archive_manifest, archive_dir, archive_dir)
        and _verify_pinned_file(archive_manifest.get("weather"), archive_dir, archive_dir)
        and _verify_pinned_file(
            archive_manifest.get("firms_availability"), archive_dir, archive_dir
        )
    )

    candidate_dir = _inside(
        candidate_builder.CANDIDATE_ROOT,
        candidate_builder.CANDIDATE_ROOT / archive_id,
        "operational_candidate_path_invalid",
    )
    candidate_manifest_path = _inside(
        candidate_dir, candidate_dir / "manifest.json", "operational_candidate_manifest_path_invalid"
    )
    candidate_manifest: dict[str, Any] | None = None
    candidate_valid = False
    if candidate_manifest_path.is_file():
        candidate_manifest = _read_json(candidate_manifest_path, "operational_candidate_manifest_invalid")
        candidate_source = candidate_manifest.get("source_archive")
        candidate_gold = candidate_manifest.get("gold_reference")
        candidate_artifacts = candidate_manifest.get("artifacts")
        archive_weather = archive_manifest.get("weather")
        archive_weather = archive_weather if isinstance(archive_weather, dict) else {}
        archive_firms = archive_manifest.get("firms_availability")
        archive_firms = archive_firms if isinstance(archive_firms, dict) else {}
        archive_artifacts = archive_manifest.get("artifacts")
        archive_artifacts = archive_artifacts if isinstance(archive_artifacts, list) else []
        normalized_weather_artifacts = [
            item for item in archive_artifacts if isinstance(item, dict)
            and item.get("path") == "silver/weather_hourly.parquet"
        ]
        candidate_row_count = candidate_manifest.get("row_count")
        candidate_artifact_rows_match = (
            isinstance(candidate_artifacts, list)
            and isinstance(candidate_row_count, int)
            and not isinstance(candidate_row_count, bool)
            and candidate_row_count > 0
            and any(isinstance(item, dict) and item.get("path") == "candidate.parquet"
                    and item.get("rows") == candidate_row_count
                    for item in candidate_artifacts)
        )
        candidate_valid = (
            candidate_matches_contract(candidate_manifest)
            and candidate_manifest.get("candidate_id") == archive_id
            and candidate_manifest.get("source_vintage_id") == archive_id
            and candidate_manifest.get("status") == "candidate_only"
            and candidate_manifest.get("training_ready") is False
            and candidate_manifest.get("label", {}).get("label_detection_any") is None
            and isinstance(candidate_source, dict)
            and candidate_source.get("archive_id") == archive_id
            and candidate_source.get("archive_manifest_sha256") == archive_manifest_sha256
            and candidate_source.get("weather_response_sha256")
            == archive_weather.get("response_sha256")
            and len(normalized_weather_artifacts) == 1
            and candidate_source.get("weather_hourly_sha256")
            == normalized_weather_artifacts[0].get("sha256")
            and candidate_source.get("firms_availability_response_sha256")
            == archive_firms.get("response_sha256")
            and isinstance(candidate_gold, dict)
            and candidate_gold.get("gold_run_id") == archive_gold_reference.get("gold_run_id")
            and candidate_gold.get("gold_manifest_sha256") == archive_gold_reference.get("gold_manifest_sha256")
            and candidate_gold.get("gold_grid_sha256") == archive_gold_reference.get("grid_sha256")
            and candidate_artifact_rows_match
            and _verify_artifacts(candidate_manifest, candidate_dir, candidate_dir)
        )

    outcome_archive_dir = _inside(
        outcome_archiver.OUTCOME_ROOT,
        outcome_archiver.OUTCOME_ROOT / archive_id,
        "operational_outcome_path_invalid",
    )
    snapshots: list[dict[str, Any]] = []
    if outcome_archive_dir.is_dir():
        for snapshot_dir in sorted(outcome_archive_dir.iterdir()):
            if not snapshot_dir.is_dir():
                continue
            resolved_snapshot = _inside(
                outcome_archive_dir, snapshot_dir, "operational_outcome_snapshot_path_invalid"
            )
            manifest_path = _inside(
                resolved_snapshot, resolved_snapshot / "manifest.json",
                "operational_outcome_manifest_path_invalid",
            )
            if not manifest_path.is_file():
                snapshots.append({"snapshot_id": snapshot_dir.name, "status": "manifest_missing",
                                  "integrity_verified": False})
                continue
            manifest = _read_json(manifest_path, "operational_outcome_manifest_invalid")
            source_vintage = manifest.get("source_forecast_vintage")
            standard_processing = manifest.get("standard_processing_availability")
            artifact_inventory = manifest.get("artifacts")
            date_range_recorded = _verify_standard_processing_date_range(
                standard_processing,
                source_vintage,
                archive_manifest,
                artifact_inventory,
                outcome_archive_dir,
            )
            integrity_verified = (
                manifest.get("archive_id") == archive_id
                and manifest.get("snapshot_id") == snapshot_dir.name
                and isinstance(source_vintage, dict)
                and source_vintage.get("archive_id") == archive_id
                and source_vintage.get("manifest_sha256") == archive_manifest_sha256
                and source_vintage.get("gold_run_id") == archive_gold_reference.get("gold_run_id")
                and source_vintage.get("gold_manifest_path")
                == f"data/wildfire_risk/{archive_gold_reference.get('gold_run_id')}/manifest.json"
                and source_vintage.get("gold_manifest_sha256")
                == archive_gold_reference.get("gold_manifest_sha256")
                and source_vintage.get("gold_grid_path") == archive_gold_reference.get("grid_path")
                and source_vintage.get("gold_grid_sha256")
                == archive_gold_reference.get("grid_sha256")
                and manifest.get("status") == "complete"
                and manifest.get("labels_assigned") is False
                and manifest.get("training_ready") is False
                and date_range_recorded
                and _verify_artifacts(manifest, ROOT, outcome_archive_dir)
            )
            snapshots.append({
                "snapshot_id": snapshot_dir.name,
                "status": manifest.get("status"),
                "integrity_verified": integrity_verified,
                "labels_assigned": manifest.get("labels_assigned"),
                "label_maturity_status": manifest.get("label_maturity_status", "unverified"),
                "standard_processing_date_range_covered": date_range_recorded,
                "standard_processing_observed_at_utc": (
                    standard_processing.get("observed_at_utc")
                    if isinstance(standard_processing, dict) else None
                ),
                "training_ready": False,
            })

    if not archive_valid:
        lifecycle_status = "source_archive_incomplete_or_invalid"
    elif not candidate_valid:
        lifecycle_status = "candidate_missing_or_invalid"
    elif any(snapshot.get("integrity_verified") for snapshot in snapshots):
        lifecycle_status = "awaiting_label_maturity"
    else:
        lifecycle_status = "awaiting_outcome_archive"

    return {
        "status": lifecycle_status,
        "archive_id": archive_id,
        "source_archive_status": archive_manifest.get("status"),
        "source_archive_integrity_verified": archive_valid,
        "gold_reference_integrity_verified": gold_reference_integrity_verified,
        "candidate_status": candidate_manifest.get("status") if candidate_manifest else "missing",
        "candidate_integrity_verified": candidate_valid,
        "outcome_snapshots": snapshots,
        "training_ready": False,
        "training_gate_reason": (
            "provider-verified label maturity and trainer-compatible row-level lineage are not established"
        ),
        "writes_or_network_requests_performed": False,
    }


def collect(args: argparse.Namespace) -> dict[str, Any]:
    collector_args = argparse.Namespace(
        gold_run_id=args.gold_run_id,
        issue_time_utc=args.issue_time_utc,
        run_time_utc=args.run_time_utc,
        forecast_hours=args.forecast_hours,
    )
    plan = vintage_collector.create_plan(collector_args)
    if not args.execute:
        return {
            "status": "dry_run",
            "collection_plan": plan,
            "candidate_action": "created automatically only after complete, as-of-valid source archive",
            "later_stage": "archive outcomes after the 24-hour target window ends",
            "training_ready": False,
            "writes_or_network_requests_performed": False,
        }

    issue_time = vintage_collector.parse_utc(args.issue_time_utc, "issue_time_utc")
    if datetime.now(UTC) >= issue_time:
        raise PipelineExecutionError("collection_must_start_before_issue_time")

    try:
        source_result = vintage_collector.execute(collector_args)
    except Exception as error:
        raise PipelineExecutionError(
            f"source_collection_failed:{type(error).__name__}",
            side_effects_may_have_occurred=True,
        ) from error
    source_result["writes_or_network_requests_performed"] = True
    if source_result.get("status") != "complete":
        return {
            "status": "source_collection_failed",
            "source": source_result,
            "candidate": "skipped",
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    if (source_result.get("training_ready") is not False
            or source_result.get("weather_input_locally_complete_and_received_by_issue_time") is not True):
        return {
            "status": "source_complete_candidate_blocked_by_readiness",
            "source": source_result,
            "candidate": "skipped",
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }

    archive_id = _safe_id(source_result.get("archive_id"))
    try:
        candidate_path = candidate_builder.write_candidate(archive_id)
        candidate_manifest = _read_json(candidate_path / "manifest.json", "operational_candidate_manifest_invalid")
        if (not candidate_matches_contract(candidate_manifest)
                or candidate_manifest.get("candidate_id") != archive_id
                or candidate_manifest.get("status") != "candidate_only"
                or candidate_manifest.get("training_ready") is not False
                or candidate_manifest.get("label", {}).get("label_detection_any") is not None):
            raise ValueError("operational_candidate_readiness_invariant_failed")
        cycle = inspect_cycle(archive_id)
        if (cycle.get("status") != "awaiting_outcome_archive"
                or cycle.get("candidate_integrity_verified") is not True):
            raise ValueError("operational_candidate_integrity_verification_failed")
    except Exception as error:
        return {
            "status": "candidate_build_failed",
            "source": source_result,
            "candidate_error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }

    return {
        "status": "awaiting_outcome_archive",
        "archive_id": archive_id,
        "source": source_result,
        "candidate": {
            "candidate_id": archive_id,
            "path": str(candidate_path),
            "row_count": candidate_manifest.get("row_count"),
            "training_ready": False,
        },
        "next_stage": "run outcomes after target_end_exclusive_utc; labels still require provider maturity verification",
        "training_ready": False,
        "writes_or_network_requests_performed": True,
    }


def capture_outcomes(args: argparse.Namespace) -> dict[str, Any]:
    archive_id = _safe_id(args.archive_id)
    try:
        cycle = inspect_cycle(archive_id)
    except (OSError, ValueError) as error:
        raise PipelineExecutionError(str(error)) from error
    if cycle["status"] not in {"awaiting_outcome_archive", "awaiting_label_maturity"}:
        raise PipelineExecutionError("outcome_capture_requires_valid_source_and_candidate")

    if cycle["status"] == "awaiting_label_maturity" and not args.allow_additional_snapshot:
        return {
            "status": "existing_outcome_snapshot_found",
            "cycle": cycle,
            "next_step": "pass --allow-additional-snapshot to preserve another immutable provider response",
            "training_ready": False,
            "writes_or_network_requests_performed": False,
        }

    plan = outcome_archiver.create_plan(archive_id)
    if not args.execute:
        return {
            "status": "dry_run",
            "outcome_plan": plan,
            "training_ready": False,
            "writes_or_network_requests_performed": False,
        }

    target_end = datetime.fromisoformat(plan["target_end_exclusive_utc"])
    if target_end.tzinfo is None or datetime.now(UTC) < target_end.astimezone(UTC):
        raise PipelineExecutionError("outcome_window_not_finished")
    try:
        result = outcome_archiver.execute(archive_id)
    except Exception as error:
        raise PipelineExecutionError(
            f"outcome_capture_failed:{type(error).__name__}",
            side_effects_may_have_occurred=True,
        ) from error
    if result.get("status") == "waiting_for_standard_processing":
        result["pipeline_status"] = "awaiting_standard_processing"
        return result
    if result.get("status") != "complete":
        return {
            "status": "outcome_capture_failed",
            "outcome": result,
            "labels_assigned": False,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    if result.get("training_ready") is not False or result.get("labels_assigned") is not False:
        raise PipelineExecutionError(
            "outcome_training_gate_invariant_failed",
            side_effects_may_have_occurred=True,
        )
    result["pipeline_status"] = (
        "awaiting_label_maturity" if result.get("status") == "complete" else "outcome_capture_failed"
    )
    result["writes_or_network_requests_performed"] = True
    return result


def create_training_plan(
    archive_ids: list[str] | None = None,
    label_bundle_id: str | None = None,
) -> dict[str, Any]:
    """Combine source readiness with a read-only prospective trainer preflight."""
    import plan_operational_training
    import train_operational_wildfire_model as trainer

    try:
        source_readiness = plan_operational_training.create_plan(archive_ids)
    except Exception as error:
        source_readiness = {
            "status": "unavailable",
            "blockers": [f"source_readiness_unavailable:{type(error).__name__}"],
            "training_ready": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "trainer_invoked": False,
        }

    if label_bundle_id is not None:
        safe_bundle_id = _safe_id(label_bundle_id)
        bundle_path = trainer.LABEL_BUNDLE_ROOT / safe_bundle_id
        discovery: dict[str, Any] = {
            "status": "explicit",
            "bundle_id": safe_bundle_id,
            "bundle_path": str(bundle_path),
            "writes_performed": False,
            "provider_requests_performed": False,
            "trainer_invoked": False,
        }
        prospective = trainer.create_plan(bundle_path)
    else:
        discovery = trainer.discover_latest_label_bundle()
        if discovery.get("status") == "found":
            bundle_path = Path(discovery["bundle_path"])
            prospective = trainer.create_plan(bundle_path)
        else:
            prospective = {
                "status": (
                    "review_required" if discovery.get("status") == "review_required"
                    else "blocked"
                ),
                "training_ready": False,
                "trainer_invoked": False,
                "writes_performed": False,
                "provider_requests_performed": False,
                "blocker": discovery.get(
                    "blocker", "no_complete_settled_label_bundle"
                ),
            }
    if not isinstance(prospective, dict):
        raise TypeError("prospective_training_plan_result_not_an_object")
    status = prospective.get("status")
    if not isinstance(status, str):
        status = "unavailable"
    return {
        "schema_version": 1,
        "status": status,
        "training_ready": prospective.get("training_ready") is True,
        "reconciliation_required": (
            prospective.get("reconciliation_required") is True
        ),
        "trainer_invoked": False,
        "writes_performed": False,
        "provider_requests_performed": False,
        "source_readiness": source_readiness,
        "source_readiness_role": "diagnostic_only; bundle trainer preflight is authoritative",
        "label_bundle_discovery": discovery,
        "label_bundle_path": (
            discovery.get("bundle_path") if discovery.get("status") in {
                "found", "explicit"
            } else None
        ),
        "prospective_training": prospective,
        "blockers": ([prospective["blocker"]]
                     if isinstance(prospective.get("blocker"), str) else []),
    }


def _local_staging_interruption_result(
    error: KeyboardInterrupt,
    plan: dict[str, Any] | None,
    execute: bool,
) -> dict[str, Any]:
    published_state: bool | None = False
    temporary_state: bool | None = False
    if execute and isinstance(plan, dict):
        try:
            published_state = local_stager._published_stage_state(plan)
        except BaseException:
            published_state = None
        try:
            temporary_state = local_stager._temporary_stage_state(plan)
        except BaseException:
            temporary_state = None
    staging_published = bool(
        getattr(error, "staging_published", False) or published_state is True
    )
    partial_staging_may_remain = bool(
        getattr(error, "partial_staging_may_remain", False)
        or published_state is None
        or temporary_state is True
        or temporary_state is None
    )
    writes_performed = bool(
        getattr(error, "staging_mutation_may_have_occurred", False)
        or staging_published
        or partial_staging_may_remain
    )
    return {
        "status": "interrupted",
        "error": str(error)[:160],
        "training_ready": False,
        "labels_assigned": False,
        "provider_requests_performed": False,
        "writes_performed": writes_performed,
        "partial_staging_may_remain": partial_staging_may_remain,
        "staging_published": staging_published,
    }


def stage_local_artifacts(args: argparse.Namespace) -> dict[str, Any]:
    """Route offline local intake through the isolated, unverified staging boundary."""
    plan: dict[str, Any] | None = None
    try:
        plan = local_stager.create_plan(args)
        args._local_staging_plan = plan
        return local_stager.execute_plan(args, plan) if args.execute else plan
    except local_stager.IntakeInterrupted as error:
        return _local_staging_interruption_result(error, plan, args.execute)
    except KeyboardInterrupt as error:
        return _local_staging_interruption_result(error, plan, args.execute)
    except local_stager.IntakeError as error:
        return {
            "status": "blocked",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "labels_assigned": False,
            "provider_requests_performed": False,
            "writes_performed": error.staging_mutation_may_have_occurred,
            "partial_staging_may_remain": error.partial_staging_may_remain,
            "storage_preflight": error.storage_preflight,
        }
    except (OSError, ValueError) as error:
        return {
            "status": "blocked",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "labels_assigned": False,
            "provider_requests_performed": False,
            "writes_performed": False,
            "partial_staging_may_remain": False,
        }


def build_reference_inventory(args: argparse.Namespace) -> dict[str, Any]:
    """Map local NRT observations to Gold spatial evidence without creating labels."""
    try:
        return reference_inventory.build(
            args.manifest, args.gold_run_id, args.execute
        )
    except reference_inventory.InventoryCleanupError as error:
        return {
            "status": "blocked",
            "error": str(error),
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", True)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", True)
            ),
        }
    except KeyboardInterrupt as error:
        return {
            "status": "interrupted",
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", False)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", False)
            ),
        }
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {
            "status": "blocked",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", False)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", False)
            ),
        }
    except Exception as error:
        return {
            "status": "failed",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "published_output": bool(
                getattr(error, "inventory_published_output", False)
            ),
            "partial_output_may_remain": bool(
                getattr(error, "inventory_partial_output_may_remain", False)
            ),
            "writes_performed": bool(
                getattr(error, "inventory_writes_may_have_occurred", False)
            ),
        }


def inspect_combined_v2_candidate(candidate_id: str) -> dict[str, Any]:
    """Read and integrity-check one v2 candidate without opening readiness gates."""
    try:
        frame, manifest = combined_v2_candidates.read_candidate_bundle(candidate_id)
    except (OSError, ValueError, TypeError, RecursionError) as error:
        code = getattr(error, "code", None)
        return {
            "schema_version": 1,
            "command": "combined-v2-candidate-audit",
            "candidate_id": candidate_id,
            "status": "blocked",
            "blockers": [code or f"candidate_audit_failed:{type(error).__name__}"],
            "artifact_hash_matches_manifest": False,
            "candidate_schema_and_semantics_validated": False,
            "source_component_hashes_verified": False,
            "source_asof_eligibility_verified": False,
            "labels_attached": False,
            "training_ready": False,
            "scoring_ready": False,
            "forecast_accepted": False,
            "model_trained": False,
            "scores_computed": False,
            "writes_performed": False,
            "network_requests_performed": False,
            "provider_requests_performed": False,
        }

    counts = frame["data_status"].value_counts().to_dict()
    return {
        "schema_version": 1,
        "command": "combined-v2-candidate-audit",
        "candidate_id": candidate_id,
        "status": "audit_complete",
        "acceptance_status": "blocked",
        "feature_contract_id": manifest["feature_contract_id"],
        "feature_contract_sha256": manifest["feature_contract_sha256"],
        "feature_snapshot_id": manifest["feature_snapshot_id"],
        "row_count": len(frame),
        "feature_complete_rows": int(counts.get("ready", 0)),
        "insufficient_data_rows": int(counts.get("insufficient_data", 0)),
        "artifact_hash_matches_manifest": True,
        "candidate_schema_and_semantics_validated": True,
        "source_component_hashes_verified": False,
        "source_asof_eligibility_verified": False,
        "lineage_claim_semantics": manifest["lineage_claim_semantics"],
        "source_evidence_reverified_on_read": False,
        "manifest_authentication": manifest["manifest_authentication"],
        "labels_attached": False,
        "training_ready": False,
        "scoring_ready": False,
        "forecast_accepted": False,
        "model_trained": False,
        "scores_computed": False,
        "writes_performed": False,
        "network_requests_performed": False,
        "provider_requests_performed": False,
        "blockers": [
            "source_component_artifacts_not_reverified",
            "source_asof_claims_not_reverified",
            "settled_labels_not_attached",
            "combined_v2_trainer_not_implemented",
            "scoring_and_serving_not_implemented",
        ],
        "execution": {
            "candidate_artifact_read": True,
            "source_artifacts_read": False,
            "model_trained": False,
            "scores_computed": False,
            "writes_performed": False,
            "network_requests_performed": False,
            "provider_requests_performed": False,
        },
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    collect_parser = subparsers.add_parser(
        "collect", help="dry-run or collect one forecast vintage and build its unlabeled candidate"
    )
    collect_parser.add_argument("--gold-run-id", default=vintage_collector.DEFAULT_GOLD_RUN_ID)
    collect_parser.add_argument("--issue-time-utc", required=True)
    collect_parser.add_argument("--run-time-utc", required=True)
    collect_parser.add_argument("--forecast-hours", type=int, default=72,
                                help="provider horizon from model initialization; target window remains 24h")
    collect_parser.add_argument("--execute", action="store_true",
                                help="contact source APIs and write a new archive and candidate")

    outcome_parser = subparsers.add_parser(
        "outcomes", help="plan or archive FIRMS observations after the target window closes"
    )
    outcome_parser.add_argument("--archive-id", required=True)
    outcome_parser.add_argument("--execute", action="store_true",
                                help="contact FIRMS and write an immutable outcome snapshot")
    outcome_parser.add_argument("--allow-additional-snapshot", action="store_true",
                                help="explicitly permit another immutable snapshot for this archive")

    status_parser = subparsers.add_parser("status", help="verify local archive/candidate/outcome lineage")
    status_parser.add_argument("--archive-id", required=True)

    evidence_parser = subparsers.add_parser(
        "evidence", help="dry-run or write candidate rows with verified positive observations"
    )
    evidence_parser.add_argument("--archive-id", required=True)
    evidence_parser.add_argument("--snapshot-id", required=True)
    evidence_parser.add_argument("--execute", action="store_true",
                                 help="write local evidence only; never calls providers or assigns labels")

    training_plan_parser = subparsers.add_parser(
        "training-plan",
        help="verify local prospective training readiness; never labels or trains",
    )
    training_plan_parser.add_argument(
        "--archive-id", action="append", dest="archive_ids",
        help="limit the read-only preflight to this candidate vintage (repeatable)",
    )
    training_plan_parser.add_argument(
        "--label-bundle",
        help="preflight this settled-label bundle ID instead of discovering the latest complete bundle",
    )

    scoring_plan_parser = subparsers.add_parser(
        "scoring-plan",
        help=(
            "read-only preflight for prospective candidate/model compatibility; "
            "never deserializes a model or creates scores"
        ),
    )
    scoring_plan_parser.add_argument(
        "--candidate-id", required=True,
        help="candidate ID under data/wildfire_refresh/operational_candidates",
    )
    scoring_plan_parser.add_argument(
        "--model-id", required=True,
        help="operational model ID under data/wildfire_risk_models/operational",
    )

    subparsers.add_parser(
        "output-contract-plan",
        help=(
            "read-only audit of the prospective prediction output contract and policy; "
            "does not read forecast data or produce scores"
        ),
    )

    subparsers.add_parser(
        "combined-v2-plan",
        help=(
            "read-only inventory of local sources, labels, candidate/model and "
            "combined-v2 readiness; never builds features or scores"
        ),
    )

    subparsers.add_parser(
        "combined-v3-training-plan",
        help=(
            "read-only v3 cohort/training readiness, including local candidate inventory "
            "and frozen split/purge checks; never reads labels, trains or scores"
        ),
    )

    source_plan_parser = subparsers.add_parser(
        "combined-v2-source-plan",
        help=(
            "verify explicit local Gold/forecast/history bundle manifests, "
            "artifact hashes and Parquet schemas; never builds features or scores"
        ),
    )
    source_plan_parser.add_argument(
        "--issue-time-utc", required=True,
        help="UTC issue time for source/as-of classification",
    )
    source_plan_parser.add_argument("--gold-run-id")
    source_plan_parser.add_argument("--forecast-vintage-id")
    source_plan_parser.add_argument("--historical-weather-bundle-id")
    source_plan_parser.add_argument("--fire-history-bundle-id")

    candidate_audit_parser = subparsers.add_parser(
        "combined-v2-candidate-audit",
        help=(
            "read one local v2 candidate and verify its artifact/schema integrity; "
            "does not reverify sources, train, score or write"
        ),
    )
    candidate_audit_parser.add_argument("--candidate-id", required=True)

    stage_parser = subparsers.add_parser(
        "stage-local",
        help=(
            "plan or stage genuine local files offline; staged files remain "
            "unverified and are not activated"
        ),
    )
    stage_parser.add_argument("--input-dir", required=True)
    stage_parser.add_argument("--stage-id", required=True)
    stage_parser.add_argument(
        "--source-kind", required=True,
        choices=sorted(local_stager.SOURCE_KINDS),
    )
    stage_parser.add_argument("--provider-claim", required=True)
    stage_parser.add_argument("--product-claim")
    stage_parser.add_argument(
        "--execute", action="store_true",
        help="copy and hash into isolated import_staging; does not promote or train",
    )

    inspect_staged_parser = subparsers.add_parser(
        "inspect-staged",
        help=(
            "read one local staged package and check its manifest/file hashes; "
            "never verifies source authenticity or enables training"
        ),
    )
    inspect_staged_parser.add_argument("--stage-id", required=True)
    inspect_staged_parser.add_argument(
        "--metadata-only", action="store_true",
        help="skip reading file contents; validates manifest paths and recorded sizes only",
    )

    reference_parser = subparsers.add_parser(
        "reference-inventory",
        help=(
            "plan or map a local hash-checked FIRMS NRT batch as retrospective "
            "Gold-spatial observations; never creates labels"
        ),
    )
    reference_parser.add_argument(
        "--manifest", required=True,
        help="local NASA FIRMS Bronze manifest inside this checkout",
    )
    reference_parser.add_argument(
        "--gold-run-id", default=reference_inventory.DEFAULT_GOLD_RUN_ID,
    )
    reference_parser.add_argument(
        "--execute", action="store_true",
        help=(
            "write a separate retrospective reference inventory under "
            "data/wildfire_reference_imports"
        ),
    )
    verify_reference_parser = subparsers.add_parser(
        "verify-reference-inventory",
        help=(
            "recheck one local retrospective FIRMS inventory; never promotes "
            "it to an operational source or label"
        ),
    )
    verify_reference_parser.add_argument("--inventory-id", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    result: dict[str, Any] | None = None
    try:
        if args.command == "collect":
            result = collect(args)
        elif args.command == "outcomes":
            result = capture_outcomes(args)
        elif args.command == "evidence":
            result = (observation_evidence.execute(args.archive_id, args.snapshot_id)
                      if args.execute else
                      observation_evidence.create_plan(args.archive_id, args.snapshot_id))
        elif args.command == "training-plan":
            result = create_training_plan(args.archive_ids, args.label_bundle)
        elif args.command == "scoring-plan":
            result = scoring_preflight.create_plan(args.candidate_id, args.model_id)
        elif args.command == "output-contract-plan":
            result = scoring_preflight.create_output_contract_plan()
        elif args.command == "combined-v2-plan":
            result = combined_v2_preflight.create_plan()
        elif args.command == "combined-v3-training-plan":
            result = combined_v3_training_preflight.create_plan()
        elif args.command == "combined-v2-source-plan":
            result = combined_v2_sources.create_source_verification_plan(
                issue_time_utc=args.issue_time_utc,
                gold_run_id=args.gold_run_id,
                forecast_vintage_id=args.forecast_vintage_id,
                historical_weather_bundle_id=args.historical_weather_bundle_id,
                fire_history_bundle_id=args.fire_history_bundle_id,
            )
        elif args.command == "combined-v2-candidate-audit":
            result = inspect_combined_v2_candidate(args.candidate_id)
        elif args.command == "stage-local":
            result = stage_local_artifacts(args)
        elif args.command == "inspect-staged":
            result = local_stager.inspect_staged_package(
                args.stage_id, verify_hashes=not args.metadata_only,
            )
        elif args.command == "reference-inventory":
            result = build_reference_inventory(args)
        elif args.command == "verify-reference-inventory":
            result = reference_inventory.verify_inventory(args.inventory_id)
        else:
            result = inspect_cycle(args.archive_id)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
        failure_statuses = {
            "source_collection_failed", "source_complete_candidate_blocked_by_readiness",
            "candidate_build_failed", "outcome_capture_failed",
        }
        if args.command == "status":
            failure_statuses.update({
                "source_archive_incomplete_or_invalid", "candidate_missing_or_invalid",
            })
        if args.command in {
            "scoring-plan", "output-contract-plan", "combined-v2-plan",
            "combined-v2-source-plan", "combined-v3-training-plan",
        }:
            return 0 if result.get("status") in {
                "preflight_ready_execution_disabled", "contract_ready",
                "inventory_complete_execution_disabled",
                "ready_for_feature_transform",
            } else 1
        if args.command == "combined-v2-candidate-audit":
            return 0 if result.get("status") == "audit_complete" else 1
        if args.command in {"stage-local", "reference-inventory"}:
            if result.get("status") in {"blocked", "failed", "interrupted"}:
                return 130 if result.get("status") == "interrupted" else 1
        if args.command == "inspect-staged":
            return 0 if result.get("status") == "inspection_complete" else 1
        if args.command == "verify-reference-inventory":
            return 0 if result.get("status") == "integrity_verified" else 1
        return 1 if result.get("status") in failure_statuses else 0
    except KeyboardInterrupt as error:
        completed_result = result if isinstance(result, dict) else {}
        if args.command == "stage-local" and not isinstance(result, dict):
            completed_result = _local_staging_interruption_result(
                error,
                getattr(args, "_local_staging_plan", None),
                args.execute,
            )
        result_status = completed_result.get("status")
        writes = bool(
            completed_result.get("writes_performed")
            or completed_result.get("writes_or_network_requests_performed")
            or getattr(error, "staging_mutation_may_have_occurred", False)
            or getattr(error, "side_effects_may_have_occurred", False)
        )
        reference_published = bool(
            completed_result.get("published_output")
            or (args.command == "reference-inventory"
                and result_status == "complete" and writes)
        )
        staging_published = bool(
            completed_result.get("staging_published")
            or (args.command == "stage-local"
                and result_status == "staged_unverified" and writes)
        )
        print(json.dumps({
            "status": "interrupted",
            "command": args.command,
            "result_status": result_status,
            "provider_requests_performed": bool(
                completed_result.get("provider_requests_performed", False)
            ),
            "writes_performed": writes,
            "published_output": reference_published,
            "partial_output_may_remain": bool(
                completed_result.get("partial_output_may_remain", False)
                or completed_result.get("partial_staging_may_remain", False)
            ),
            "staging_published": staging_published,
        }, ensure_ascii=False), file=sys.stderr, flush=True)
        return 130
    except Exception as error:
        side_effects_may_have_occurred = bool(
            getattr(error, "side_effects_may_have_occurred", False)
        )
        print(json.dumps({
            "status": "failed",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "writes_or_network_requests_performed": side_effects_may_have_occurred,
            "side_effects_may_have_occurred": side_effects_may_have_occurred,
        }, ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
