"""Materialize positive-observation evidence without assigning labels or training.

The builder joins one hash-verified forecast candidate with one verified FIRMS
outcome snapshot. It records qualifying observed positives while leaving every
canonical label null: an unmatched cell is not evidence of a negative, and the
product date-range check does not establish label maturity or observability.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd

import archive_operational_outcomes as outcome_archiver
import build_operational_candidate as candidate_builder
import archive_operational_vintages as vintage_collector
from wildfire_prospective_contracts import (
    FEATURE_CONTRACT_ID,
    FEATURE_CONTRACT_SHA256,
    LABEL_CONTRACT_ID,
    LABEL_CONTRACT_SHA256,
    candidate_matches_contract,
)


ROOT = Path(__file__).resolve().parent
EVIDENCE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_observation_evidence"
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
UTC = timezone.utc
EVIDENCE_COLUMNS = [
    "study_region_membership_verified",
    "study_region_membership",
    "worldcover_point_class_verified",
    "worldcover_point_class",
    "gold_forest_cell_eligible",
    "grid_assignment_status",
    "gold_positive_condition_status",
    "observation_meets_gold_positive_conditions",
]


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not SAFE_ID.fullmatch(value):
        raise ValueError(f"{field}_invalid")
    return value


def _pipeline_module():
    # Lazy import avoids a cycle when the coordinator exposes this as a subcommand.
    import wildfire_operational_pipeline

    return wildfire_operational_pipeline


def _read_json(path: Path, code: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _sha256(path: Path) -> str:
    return _pipeline_module()._sha256(path)


def _inside(root: Path, path: Path, code: str) -> Path:
    return _pipeline_module()._inside(root, path, code)


def _evidence_root() -> Path:
    root = ROOT.resolve()
    resolved = EVIDENCE_ROOT.resolve()
    if not resolved.is_relative_to(root) or resolved == root:
        raise ValueError("observation_evidence_root_outside_repository")
    return resolved


def _evidence_output_dir(archive_id: str, snapshot_id: str) -> Path:
    root = _evidence_root()
    return _inside(
        root, root / archive_id / snapshot_id,
        "observation_evidence_output_path_invalid",
    )


def _manifest_artifact(manifest: dict[str, Any], relative: str,
                       base: Path, allowed_root: Path, code: str) -> tuple[Path, dict[str, Any]]:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list):
        raise ValueError(f"{code}_inventory_missing")
    matches = [item for item in artifacts if isinstance(item, dict)
               and isinstance(item.get("path"), str)
               and item["path"].replace("\\", "/").casefold() == relative.casefold()]
    if len(matches) != 1:
        raise ValueError(f"{code}_inventory_reference_invalid")
    item = matches[0]
    path = _inside(allowed_root, base / item["path"], f"{code}_path_invalid")
    if (not path.is_file() or item.get("sha256") != _sha256(path)
            or item.get("bytes") != path.stat().st_size):
        raise ValueError(f"{code}_integrity_mismatch")
    return path, item


def _utc(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError(f"{field}_invalid") from error
    else:
        raise ValueError(f"{field}_missing")
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_not_utc")
    return parsed.astimezone(UTC)


def _utc_series(series: pd.Series, field: str) -> pd.Series:
    """Parse timestamps while rejecting naive values instead of assuming UTC."""
    return pd.Series(
        [pd.Timestamp(_utc(value, field)) for value in series],
        index=series.index,
        dtype="datetime64[ns, UTC]",
    )


def _bool_series(series: pd.Series, field: str) -> pd.Series:
    if pd.api.types.is_bool_dtype(series.dtype):
        return series.fillna(False).astype(bool)
    normalized = series.astype("string").str.strip().str.casefold()
    invalid = normalized.notna() & ~normalized.isin({"true", "false"})
    if invalid.any():
        raise ValueError(f"{field}_invalid_boolean")
    return normalized.eq("true").fillna(False).astype(bool)


def _verified_inputs(archive_id: str, snapshot_id: str) -> dict[str, Any]:
    archive_id = _safe_id(archive_id, "archive_id")
    snapshot_id = _safe_id(snapshot_id, "snapshot_id")
    pipeline = _pipeline_module()
    for source_root, code in (
        (vintage_collector.ARCHIVE_ROOT, "source_archive_root_outside_repository"),
        (candidate_builder.CANDIDATE_ROOT, "candidate_root_outside_repository"),
        (outcome_archiver.OUTCOME_ROOT, "outcome_root_outside_repository"),
    ):
        _inside(ROOT, source_root, code)
    status = pipeline.inspect_cycle(archive_id)
    if status.get("source_archive_integrity_verified") is not True:
        raise ValueError("source_archive_integrity_not_verified")
    if status.get("candidate_integrity_verified") is not True:
        raise ValueError("candidate_integrity_not_verified")
    matches = [item for item in status.get("outcome_snapshots", [])
               if isinstance(item, dict) and item.get("snapshot_id") == snapshot_id]
    if len(matches) != 1 or matches[0].get("integrity_verified") is not True:
        raise ValueError("outcome_snapshot_integrity_not_verified")

    candidate_dir = _inside(
        candidate_builder.CANDIDATE_ROOT,
        candidate_builder.CANDIDATE_ROOT / archive_id,
        "candidate_path_invalid",
    )
    candidate_manifest_path = _inside(
        candidate_dir, candidate_dir / "manifest.json", "candidate_manifest_path_invalid"
    )
    candidate_manifest = _read_json(candidate_manifest_path, "candidate_manifest_invalid")
    candidate_path, candidate_artifact = _manifest_artifact(
        candidate_manifest, "candidate.parquet", candidate_dir, candidate_dir,
        "candidate_artifact",
    )
    candidate_manifest_sha256 = _sha256(candidate_manifest_path)

    outcome_archive_dir = _inside(
        outcome_archiver.OUTCOME_ROOT,
        outcome_archiver.OUTCOME_ROOT / archive_id,
        "outcome_archive_path_invalid",
    )
    outcome_dir = _inside(
        outcome_archive_dir, outcome_archive_dir / snapshot_id,
        "outcome_snapshot_path_invalid",
    )
    outcome_manifest_path = _inside(
        outcome_dir, outcome_dir / "manifest.json", "outcome_manifest_path_invalid"
    )
    outcome_manifest = _read_json(outcome_manifest_path, "outcome_manifest_invalid")
    outcome_manifest_sha256 = _sha256(outcome_manifest_path)
    observation_path, observation_artifact = _manifest_artifact(
        outcome_manifest,
        f"data/wildfire_refresh/operational_outcomes/{archive_id}/{snapshot_id}/silver/firms_target_window_detections.csv",
        ROOT,
        outcome_dir,
        "outcome_observation_artifact",
    )

    source_archive_dir = _inside(
        vintage_collector.ARCHIVE_ROOT,
        vintage_collector.ARCHIVE_ROOT / archive_id,
        "source_archive_path_invalid",
    )
    source_manifest_path = _inside(
        source_archive_dir,
        source_archive_dir / "manifest.json",
        "source_manifest_path_invalid",
    )
    source_manifest_sha256 = _sha256(source_manifest_path)
    gold = candidate_manifest.get("gold_reference")
    source = candidate_manifest.get("source_archive")
    outcome_source = outcome_manifest.get("source_forecast_vintage")
    if (candidate_manifest.get("candidate_id") != archive_id
            or candidate_manifest.get("status") != "candidate_only"
            or candidate_manifest.get("training_ready") is not False
            or not candidate_matches_contract(candidate_manifest)
            or not isinstance(source, dict) or source.get("archive_id") != archive_id
            or source.get("archive_manifest_sha256") != source_manifest_sha256
            or not isinstance(gold, dict)
            or not isinstance(outcome_source, dict)
            or outcome_manifest.get("snapshot_id") != snapshot_id
            or outcome_manifest.get("archive_id") != archive_id
            or outcome_source.get("archive_id") != archive_id
            or outcome_source.get("manifest_sha256") != source_manifest_sha256
            or outcome_source.get("gold_run_id") != gold.get("gold_run_id")
            or outcome_source.get("gold_manifest_sha256") != gold.get("gold_manifest_sha256")
            or outcome_source.get("gold_grid_sha256") != gold.get("gold_grid_sha256")):
        raise ValueError("operational_observation_lineage_mismatch")
    return {
        "archive_id": archive_id,
        "snapshot_id": snapshot_id,
        "candidate_dir": candidate_dir,
        "candidate_manifest": candidate_manifest,
        "candidate_manifest_sha256": candidate_manifest_sha256,
        "candidate_path": candidate_path,
        "candidate_artifact": candidate_artifact,
        "outcome_dir": outcome_dir,
        "outcome_manifest": outcome_manifest,
        "outcome_manifest_sha256": outcome_manifest_sha256,
        "observation_path": observation_path,
        "observation_artifact": observation_artifact,
        "source_manifest_sha256": source_manifest_sha256,
        "gold_reference": gold,
    }


def _build_frame(inputs: dict[str, Any]) -> tuple[pd.DataFrame, dict[str, Any]]:
    candidate = pd.read_parquet(inputs["candidate_path"])
    required_candidate = {
        "grid_id", "issue_time_utc", "target_start_utc",
        "target_end_exclusive_utc", "source_vintage_id", "gold_run_id",
        "gold_manifest_sha256", "gold_grid_sha256", "label_detection_any",
        "label_available_at_utc", "training_ready",
    }
    if not required_candidate.issubset(candidate.columns):
        raise ValueError("candidate_schema_missing")
    if (candidate.empty or candidate.grid_id.isna().any()
            or candidate.grid_id.astype(str).duplicated().any()):
        raise ValueError("candidate_grid_keys_invalid")
    if candidate.label_detection_any.notna().any() or candidate.label_available_at_utc.notna().any():
        raise ValueError("candidate_contains_canonical_labels")
    if not candidate.training_ready.eq(False).all():
        raise ValueError("candidate_training_state_unexpected")

    candidate_manifest = inputs["candidate_manifest"]
    outcome_manifest = inputs["outcome_manifest"]
    issue_time = _utc(candidate_manifest.get("issue_time_utc"), "candidate_issue_time")
    target = candidate_manifest.get("target_window")
    if not isinstance(target, dict):
        raise ValueError("candidate_target_window_missing")
    target_start = _utc(target.get("start_inclusive_utc"), "candidate_target_start")
    target_end = _utc(target.get("end_exclusive_utc"), "candidate_target_end")
    if target_start != issue_time or target_end - issue_time != timedelta(hours=24):
        raise ValueError("candidate_target_window_invalid")

    candidate_issue = _utc_series(candidate.issue_time_utc, "candidate_row_issue_time")
    candidate_start = _utc_series(candidate.target_start_utc, "candidate_row_target_start")
    candidate_end = _utc_series(candidate.target_end_exclusive_utc, "candidate_row_target_end")
    if (not candidate_issue.eq(pd.Timestamp(issue_time)).all()
            or not candidate_start.eq(pd.Timestamp(target_start)).all()
            or not candidate_end.eq(pd.Timestamp(target_end)).all()
            or not candidate.source_vintage_id.astype(str).eq(inputs["archive_id"]).all()
            or not candidate.gold_run_id.astype(str).eq(
                str(inputs["gold_reference"].get("gold_run_id"))
            ).all()
            or not candidate.gold_manifest_sha256.astype(str).eq(
                str(inputs["gold_reference"].get("gold_manifest_sha256"))
            ).all()
            or not candidate.gold_grid_sha256.astype(str).eq(
                str(inputs["gold_reference"].get("gold_grid_sha256"))
            ).all()):
        raise ValueError("candidate_row_lineage_or_window_mismatch")

    source_vintage = outcome_manifest.get("source_forecast_vintage")
    if (not isinstance(source_vintage, dict)
            or _utc(source_vintage.get("issue_time_utc"), "outcome_issue_time") != issue_time
            or _utc(source_vintage.get("target_end_exclusive_utc"), "outcome_target_end") != target_end
            or outcome_manifest.get("status") != "complete"
            or outcome_manifest.get("labels_assigned") is not False
            or outcome_manifest.get("training_ready") is not False):
        raise ValueError("outcome_manifest_window_or_state_invalid")

    observations = pd.read_csv(inputs["observation_path"])
    required_observation = {
        "acq_datetime_utc", "grid_id", *EVIDENCE_COLUMNS,
    }
    if not required_observation.issubset(observations.columns):
        raise ValueError("outcome_observation_schema_missing")
    expected_rows = outcome_manifest.get("target_window_unique_record_count")
    if (not isinstance(expected_rows, int) or isinstance(expected_rows, bool)
            or expected_rows != len(observations)):
        raise ValueError("outcome_observation_row_count_mismatch")
    observed_at = _utc_series(observations.acq_datetime_utc, "outcome_observation_time")
    if not (
        observed_at.ge(pd.Timestamp(issue_time))
        & observed_at.lt(pd.Timestamp(target_end))
    ).all():
        raise ValueError("outcome_observation_outside_target_window")

    condition_met = _bool_series(
        observations.observation_meets_gold_positive_conditions,
        "positive_condition",
    )
    condition_status_positive = (
        observations.gold_positive_condition_status.astype("string")
        .str.strip().str.casefold().eq("observed_positive_condition_met").fillna(False)
    )
    spatial_positive = (
        _bool_series(observations.study_region_membership_verified,
                     "study_region_membership_verified")
        & observations.study_region_membership.astype("string").str.strip().str.casefold()
          .eq("inside_study_region").fillna(False)
        & _bool_series(observations.worldcover_point_class_verified,
                       "worldcover_point_class_verified")
        & pd.to_numeric(observations.worldcover_point_class, errors="coerce").eq(10)
        & _bool_series(observations.gold_forest_cell_eligible,
                       "gold_forest_cell_eligible")
        & observations.grid_assignment_status.astype("string").str.strip().str.casefold()
          .eq("grid_cell_index_match").fillna(False)
        & observations.grid_id.notna()
    )
    if (not condition_status_positive.eq(condition_met).all()
            or not spatial_positive.eq(condition_met).all()):
        raise ValueError("positive_observation_flag_status_or_spatial_checks_inconsistent")

    candidate_ids = set(candidate.grid_id.astype(str))
    positive_ids = set(observations.loc[condition_met, "grid_id"].dropna().astype(str))
    if not positive_ids.issubset(candidate_ids):
        raise ValueError("positive_observation_not_in_candidate_grid")
    positive_counts = (
        observations.loc[condition_met]
        .groupby("grid_id", sort=False).size()
        .reindex(candidate.grid_id.astype(str), fill_value=0)
    )
    result = candidate.copy()
    result["observed_positive_evidence"] = positive_counts.to_numpy(dtype="int64") > 0
    result["observed_positive_observation_count"] = positive_counts.to_numpy(dtype="int32")
    result["observed_positive_evidence_status"] = result[
        "observed_positive_evidence"
    ].map({
        True: "qualifying_firms_observation_present_label_unmatured",
        False: "no_qualifying_observation_not_a_negative_label",
    })
    result["outcome_snapshot_id"] = inputs["snapshot_id"]
    result["outcome_manifest_sha256"] = inputs["outcome_manifest_sha256"]
    result["outcome_observation_sha256"] = inputs["observation_artifact"]["sha256"]
    result["label_maturity_status"] = "unverified"
    result["label_available_at_utc"] = pd.Series(
        pd.NaT, index=result.index, dtype="datetime64[ns, UTC]"
    )
    result["training_ready"] = False
    if result.label_detection_any.notna().any() or result.training_ready.ne(False).any():
        raise ValueError("observation_evidence_readiness_invariant_failed")

    summary = {
        "candidate_rows": int(len(candidate)),
        "outcome_observation_rows": int(len(observations)),
        "qualifying_positive_observations": int(condition_met.sum()),
        "cells_with_positive_evidence": int(result.observed_positive_evidence.sum()),
        "cells_without_positive_evidence": int((~result.observed_positive_evidence).sum()),
        "unverified_condition_rows": int(
            observations.observation_meets_gold_positive_conditions.isna().sum()
        ),
        "canonical_labels_assigned": False,
        "negative_labels_assigned": False,
        "label_maturity_status": "unverified",
        "training_ready": False,
    }
    return result, summary


def _verify_existing(inputs: dict[str, Any], output_dir: Path) -> dict[str, Any]:
    manifest_path = _inside(
        output_dir, output_dir / "manifest.json", "observation_evidence_manifest_path_invalid"
    )
    manifest = _read_json(manifest_path, "observation_evidence_manifest_invalid")
    artifact_path, artifact = _manifest_artifact(
        manifest, "observed_positive_evidence.parquet", output_dir, output_dir,
        "observation_evidence_artifact",
    )
    schema_version = manifest.get("schema_version")
    if (not isinstance(schema_version, int) or isinstance(schema_version, bool)
            or schema_version != 1
            or manifest.get("evidence_id") != inputs["snapshot_id"]
            or manifest.get("source_vintage_id") != inputs["archive_id"]
            or manifest.get("outcome_snapshot_id") != inputs["snapshot_id"]
            or manifest.get("status") != "observation_evidence_only"
            or manifest.get("labels_assigned") is not False
            or manifest.get("negative_labels_assigned") is not False
            or manifest.get("training_ready") is not False
            or manifest.get("feature_contract_id") != FEATURE_CONTRACT_ID
            or manifest.get("feature_contract_sha256") != FEATURE_CONTRACT_SHA256
            or manifest.get("label_contract_id") != LABEL_CONTRACT_ID
            or manifest.get("label_contract_sha256") != LABEL_CONTRACT_SHA256
            or manifest.get("source_archive", {}).get("source_manifest_sha256")
            != inputs["source_manifest_sha256"]
            or manifest.get("candidate", {}).get("manifest_sha256")
            != inputs["candidate_manifest_sha256"]
            or manifest.get("outcome", {}).get("manifest_sha256")
            != inputs["outcome_manifest_sha256"]
            or not isinstance(manifest.get("gold_reference"), dict)
            or manifest["gold_reference"] != inputs["gold_reference"]
            or artifact.get("rows") != manifest.get("summary", {}).get("candidate_rows")):
        raise ValueError("existing_observation_evidence_lineage_invalid")
    return {
        "status": "existing_evidence_verified",
        "archive_id": inputs["archive_id"],
        "snapshot_id": inputs["snapshot_id"],
        "output_dir": str(output_dir),
        "manifest_sha256": _sha256(manifest_path),
        "artifact_sha256": _sha256(artifact_path),
        "summary": manifest.get("summary", {}),
        "training_ready": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "writes_performed": False,
    }


def create_plan(archive_id: str, snapshot_id: str) -> dict[str, Any]:
    inputs = _verified_inputs(archive_id, snapshot_id)
    output_dir = _evidence_output_dir(inputs["archive_id"], inputs["snapshot_id"])
    if output_dir.exists():
        return _verify_existing(inputs, output_dir)
    frame, summary = _build_frame(inputs)
    return {
        "status": "ready_for_observation_evidence_materialization",
        "archive_id": inputs["archive_id"],
        "snapshot_id": inputs["snapshot_id"],
        "candidate_manifest_sha256": inputs["candidate_manifest_sha256"],
        "outcome_manifest_sha256": inputs["outcome_manifest_sha256"],
        "source_manifest_sha256": inputs["source_manifest_sha256"],
        "gold_reference": inputs["gold_reference"],
        "summary": summary,
        "row_count": int(len(frame)),
        "would_write_to": str(output_dir),
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "training_ready": False,
    }


def execute(archive_id: str, snapshot_id: str) -> dict[str, Any]:
    inputs = _verified_inputs(archive_id, snapshot_id)
    evidence_root = _evidence_root()
    output_dir = _evidence_output_dir(inputs["archive_id"], inputs["snapshot_id"])
    if output_dir.exists():
        return _verify_existing(inputs, output_dir)
    frame, summary = _build_frame(inputs)

    parent = output_dir.parent
    try:
        parent.mkdir(parents=True, exist_ok=True)
        stage_dir = _inside(
            evidence_root,
            parent / f".{inputs['snapshot_id']}.partial-{uuid.uuid4().hex}",
            "observation_evidence_stage_path_invalid",
        )
        stage_dir.mkdir(exist_ok=False)
        evidence_path = stage_dir / "observed_positive_evidence.parquet"
        frame.to_parquet(evidence_path, index=False)
        evidence_sha256 = _sha256(evidence_path)
        manifest = {
        "schema_version": 1,
        "evidence_id": inputs["snapshot_id"],
        "status": "observation_evidence_only",
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_vintage_id": inputs["archive_id"],
        "outcome_snapshot_id": inputs["snapshot_id"],
        "feature_contract_id": FEATURE_CONTRACT_ID,
        "feature_contract_sha256": FEATURE_CONTRACT_SHA256,
        "label_contract_id": LABEL_CONTRACT_ID,
        "label_contract_sha256": LABEL_CONTRACT_SHA256,
        "source_archive": {
            "archive_id": inputs["archive_id"],
            "source_manifest_sha256": inputs["source_manifest_sha256"],
        },
        "candidate": {
            "candidate_id": inputs["archive_id"],
            "manifest_sha256": inputs["candidate_manifest_sha256"],
            "artifact_path": "candidate.parquet",
            "artifact_sha256": inputs["candidate_artifact"]["sha256"],
        },
        "outcome": {
            "snapshot_id": inputs["snapshot_id"],
            "manifest_sha256": inputs["outcome_manifest_sha256"],
            "observation_path": inputs["observation_artifact"]["path"],
            "observation_sha256": inputs["observation_artifact"]["sha256"],
        },
        "gold_reference": inputs["gold_reference"],
        "target_semantics": {
            "start_inclusive_utc": inputs["candidate_manifest"]["target_window"]["start_inclusive_utc"],
            "end_exclusive_utc": inputs["candidate_manifest"]["target_window"]["end_exclusive_utc"],
            "qualifying_positive_evidence": (
                "FIRMS observation whose stored Gold checks confirm study region, "
                "WorldCover class 10, Gold forest eligibility and grid assignment"
            ),
            "no_observation_semantics": "unknown_not_a_negative",
            "label_maturity_status": "unverified",
            "label_available_at_utc": None,
        },
        "labels_assigned": False,
        "negative_labels_assigned": False,
        "training_ready": False,
        "summary": summary,
        "artifacts": [{
            "path": evidence_path.name,
            "sha256": evidence_sha256,
            "bytes": evidence_path.stat().st_size,
            "rows": len(frame),
            "role": "candidate_rows_with_observed_positive_evidence_only_not_labels",
        }],
        "provider_requests_performed": False,
        "trainer_invoked": False,
        }
        manifest_path = stage_dir / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
            newline="\n",
        )
        if output_dir.exists():
            raise FileExistsError("observation_evidence_snapshot_already_exists")
        os.rename(stage_dir, output_dir)
    except Exception as error:
        raise EvidenceWriteError("observation_evidence_write_failed") from error
    return {
        "status": "observation_evidence_only",
        "archive_id": inputs["archive_id"],
        "snapshot_id": inputs["snapshot_id"],
        "output_dir": str(output_dir),
        "summary": summary,
        "labels_assigned": False,
        "training_ready": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "writes_performed": True,
    }


class EvidenceWriteError(RuntimeError):
    """A local evidence write failed after filesystem side effects may have started."""

    side_effects_may_have_occurred = True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-id", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--execute", action="store_true",
                        help="write a separate immutable evidence snapshot; never assigns labels or trains")
    args = parser.parse_args(argv)
    try:
        result = (execute(args.archive_id, args.snapshot_id) if args.execute
                  else create_plan(args.archive_id, args.snapshot_id))
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    except Exception as error:
        print(json.dumps({"status": "blocked",
                          "error": f"{type(error).__name__}:{str(error)[:160]}",
                          "labels_assigned": False,
                          "training_ready": False,
                          "provider_requests_performed": False,
                          "trainer_invoked": False,
                          "writes_or_network_requests_performed": bool(
                              getattr(error, "side_effects_may_have_occurred", False)
                          ),
                          "side_effects_may_have_occurred": bool(
                              getattr(error, "side_effects_may_have_occurred", False)
                          )},
                         ensure_ascii=False, indent=2), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
