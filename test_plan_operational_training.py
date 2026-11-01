from __future__ import annotations

import json
import hashlib

import pandas as pd
import pytest

import plan_operational_training as training_plan
import wildfire_operational_pipeline as pipeline
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    FEATURE_CONTRACT_ID,
    PREDICTOR_COLUMNS,
    candidate_contract_fields,
)


def _candidate_fixture(candidate_dir):
    candidate_dir.mkdir(parents=True)
    issue = pd.Timestamp("2026-10-31T00:00:00Z")
    received = pd.Timestamp("2026-10-30T23:50:00Z")
    frame = pd.DataFrame({
        **{name: pd.Series([1.0], dtype="float32") for name in PREDICTOR_COLUMNS},
        "grid_id": ["grid-a"],
        "issue_time_utc": [issue],
        "source_vintage_id": ["vintage_fixture"],
        "target_start_utc": [issue],
        "target_end_exclusive_utc": [issue + pd.Timedelta(24, unit="h")],
        "weather_available_at_utc": [received],
        "label_detection_any": pd.Series([pd.NA], dtype="Int8"),
    })
    parquet_path = candidate_dir / "candidate.parquet"
    frame.to_parquet(parquet_path, index=False)
    source_root = (
        candidate_dir.parent.parent / "operational_sources"
        if candidate_dir.parent.name == "operational_candidates"
        else candidate_dir.parent / "operational_sources"
    )
    source_dir = source_root / "vintage_fixture"
    source_weather_path = source_dir / "silver" / "weather_hourly.parquet"
    source_weather_path.parent.mkdir(parents=True)
    pd.DataFrame({
        "issue_time_utc": [issue],
        "available_at_utc": [received],
    }).to_parquet(source_weather_path, index=False)
    source_weather_hash = hashlib.sha256(source_weather_path.read_bytes()).hexdigest()
    source_manifest = {
        "schema_version": 2,
        "archive_id": "vintage_fixture",
        "status": "complete",
        "training_ready": False,
        "issue_time_utc": issue.isoformat(),
        "weather_input_locally_complete_and_received_by_issue_time": True,
        "weather": {
            "response_received_at_utc": received.isoformat(),
            "weather_input_locally_complete_and_received_by_issue_time": True,
            "core_values_complete": True,
            "provider_publication_time_verified": False,
            "response_sha256": "a" * 64,
        },
        "artifacts": [{
            "path": "silver/weather_hourly.parquet",
            "sha256": source_weather_hash,
            "bytes": source_weather_path.stat().st_size,
            "rows": 1,
        }],
    }
    source_manifest_path = source_dir / "manifest.json"
    source_manifest_path.write_text(json.dumps(source_manifest), encoding="utf-8")
    manifest = {
        **candidate_contract_fields(),
        "schema_version": 1,
        "candidate_id": "vintage_fixture",
        "source_vintage_id": "vintage_fixture",
        "status": "candidate_only",
        "training_ready": False,
        "issue_time_utc": issue.isoformat(),
        "target_window": {
            "start_inclusive_utc": issue.isoformat(),
            "end_exclusive_utc": (issue + pd.Timedelta(24, unit="h")).isoformat(),
            "horizon_hours": 24,
        },
        "weather": {
            "response_received_at_utc": received.isoformat(),
            "response_received_by_issue_time": True,
            "provider_publication_time_verified": False,
            "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
        },
        "source_archive": {
            "archive_id": "vintage_fixture",
            "archive_manifest_sha256": hashlib.sha256(
                source_manifest_path.read_bytes()
            ).hexdigest(),
            "weather_response_sha256": "a" * 64,
            "weather_hourly_sha256": source_weather_hash,
        },
        "row_count": 1,
        "artifacts": [{"path": "candidate.parquet", "rows": 1}],
    }
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return manifest


def test_training_plan_is_fail_closed_and_never_invokes_training(tmp_path, monkeypatch):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_root.mkdir(parents=True)
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)

    result = training_plan.create_plan()

    assert result["status"] == "blocked"
    assert result["training_ready"] is False
    assert result["trainer_invoked"] is False
    assert result["provider_requests_performed"] is False
    assert result["writes_performed"] is False
    assert result["feature_contract"]["contract_id"] == FEATURE_CONTRACT_ID
    assert result["counts"]["candidate_vintages_verified"] == 0
    assert result["counts"]["positive_labels"] == 0
    assert result["counts"]["negative_labels"] == 0
    assert result["checks"]["prospective_trainer_registered"] is True
    assert "prospective_trainer_compatible_with_feature_contract_not_registered" not in result[
        "blockers"
    ]
    assert "no_integrity_verified_candidate_vintages_with_current_feature_contract" in result[
        "blockers"
    ]


def test_training_plan_validates_feature_artifact_and_keeps_labels_unknown(
    tmp_path, monkeypatch,
):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_dir = candidate_root / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(
        training_plan.vintage_collector, "ARCHIVE_ROOT", candidate_root.parent / "operational_sources"
    )
    monkeypatch.setattr(training_plan.pipeline, "inspect_cycle", lambda _archive_id: {
        "candidate_integrity_verified": True,
        "source_archive_integrity_verified": True,
        "outcome_snapshots": [],
    })

    result = training_plan.create_plan(["vintage_fixture"])

    assert result["counts"]["candidate_vintages_verified"] == 1
    assert result["counts"]["unknown_candidate_rows"] == manifest["row_count"]
    assert result["counts"]["settled_label_rows"] == 0
    assert result["input_vintages"][0]["collector_recorded_available_by_issue_time"] is True
    assert result["input_vintages"][0]["provider_publication_time_verified"] is False
    assert result["training_ready"] is False
    assert "forecast_not_verified_available_by_issue_time" not in result["blockers"]
    assert (
        "trusted_maturity_and_per_cell_opportunity_proof_producer_not_implemented_or_pinned"
        in result["blockers"]
    )


@pytest.mark.parametrize(
    ("source_received_at", "source_available_by_issue"),
    [
        ("2026-10-31T00:01:00Z", False),
        ("2026-10-30T23:55:00Z", True),
    ],
)
def test_training_plan_rejects_candidate_receipt_that_disagrees_with_pinned_source(
    tmp_path, monkeypatch, source_received_at, source_available_by_issue,
):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_dir = candidate_root / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    source_dir = candidate_root.parent / "operational_sources" / "vintage_fixture"
    source_manifest_path = source_dir / "manifest.json"
    source_manifest = json.loads(source_manifest_path.read_text(encoding="utf-8"))
    source_receipt = pd.Timestamp(source_received_at)
    source_weather_path = source_dir / "silver" / "weather_hourly.parquet"
    source_weather = pd.read_parquet(source_weather_path)
    source_weather["available_at_utc"] = source_receipt
    source_weather.to_parquet(source_weather_path, index=False)
    source_manifest["weather_input_locally_complete_and_received_by_issue_time"] = source_available_by_issue
    source_manifest["weather"]["weather_input_locally_complete_and_received_by_issue_time"] = source_available_by_issue
    source_manifest["weather"]["response_received_at_utc"] = source_receipt.isoformat()
    source_artifact = source_manifest["artifacts"][0]
    source_artifact["sha256"] = hashlib.sha256(source_weather_path.read_bytes()).hexdigest()
    source_artifact["bytes"] = source_weather_path.stat().st_size
    source_manifest_path.write_text(json.dumps(source_manifest), encoding="utf-8")
    manifest["source_archive"]["archive_manifest_sha256"] = hashlib.sha256(
        source_manifest_path.read_bytes()
    ).hexdigest()
    manifest["source_archive"]["weather_hourly_sha256"] = source_artifact["sha256"]
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(
        training_plan.vintage_collector, "ARCHIVE_ROOT", candidate_root.parent / "operational_sources"
    )
    monkeypatch.setattr(training_plan.pipeline, "inspect_cycle", lambda _archive_id: {
        "candidate_integrity_verified": True,
        "source_archive_integrity_verified": True,
        "outcome_snapshots": [],
    })

    result = training_plan.create_plan(["vintage_fixture"])

    assert result["counts"]["candidate_vintages_verified"] == 0
    assert result["counts"]["feature_contract_mismatches"] == 1


def test_training_plan_rejects_candidate_contract_mismatch(tmp_path, monkeypatch):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_dir = candidate_root / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    manifest["feature_contract_id"] = "retrospective_gold_features_v1"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(
        training_plan.vintage_collector, "ARCHIVE_ROOT", candidate_root.parent / "operational_sources"
    )
    monkeypatch.setattr(training_plan.pipeline, "inspect_cycle", lambda _archive_id: {
        "candidate_integrity_verified": True,
        "source_archive_integrity_verified": True,
        "outcome_snapshots": [],
    })

    result = training_plan.create_plan(["vintage_fixture"])

    assert result["counts"]["candidate_vintages_verified"] == 0
    assert result["counts"]["feature_contract_mismatches"] == 1


def test_training_plan_rejects_unbacked_provider_publication_claim(tmp_path, monkeypatch):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_dir = candidate_root / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    manifest["weather"]["provider_publication_time_verified"] = True
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(
        training_plan.vintage_collector, "ARCHIVE_ROOT", candidate_root.parent / "operational_sources"
    )
    monkeypatch.setattr(training_plan.pipeline, "inspect_cycle", lambda _archive_id: {
        "candidate_integrity_verified": True,
        "source_archive_integrity_verified": True,
        "outcome_snapshots": [],
    })

    result = training_plan.create_plan(["vintage_fixture"])

    assert result["counts"]["candidate_vintages_verified"] == 0
    assert result["counts"]["feature_contract_mismatches"] == 1


@pytest.mark.parametrize(
    "mutation",
    ["foreign_vintage", "foreign_issue", "null_grid", "naive_timestamp",
     "late_availability"],
)
def test_training_plan_rejects_semantically_inconsistent_candidate_rows(
    tmp_path, mutation,
):
    candidate_dir = tmp_path / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    parquet_path = candidate_dir / "candidate.parquet"
    frame = pd.read_parquet(parquet_path)
    if mutation == "foreign_vintage":
        frame.loc[0, "source_vintage_id"] = "other_vintage"
    elif mutation == "foreign_issue":
        frame.at[0, "issue_time_utc"] = pd.Timestamp("2026-10-31T01:00:00Z")
    elif mutation == "null_grid":
        frame.loc[0, "grid_id"] = None
    elif mutation == "naive_timestamp":
        frame["issue_time_utc"] = frame["issue_time_utc"].dt.tz_localize(None)
    elif mutation == "late_availability":
        frame.at[0, "weather_available_at_utc"] = pd.Timestamp("2026-10-31T00:01:00Z")
    frame.to_parquet(parquet_path, index=False)

    assert not training_plan._candidate_artifact_matches_contract(
        candidate_dir, manifest, "vintage_fixture"
    )


def test_training_plan_rejects_unreadable_candidate_parquet(tmp_path):
    candidate_dir = tmp_path / "vintage_fixture"
    manifest = _candidate_fixture(candidate_dir)
    (candidate_dir / "candidate.parquet").write_bytes(b"not a parquet file")

    assert not training_plan._candidate_artifact_matches_contract(
        candidate_dir, manifest, "vintage_fixture"
    )


def test_training_plan_reports_failed_source_archive(tmp_path, monkeypatch):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    source_root = repository / "data" / "wildfire_refresh" / "operational_sources"
    candidate_root.mkdir(parents=True)
    failed_dir = source_root / "vintage_failed"
    failed_dir.mkdir(parents=True)
    (failed_dir / "manifest.json").write_text(json.dumps({
        "schema_version": 1,
        "archive_id": "vintage_failed",
        "status": "failed",
    }), encoding="utf-8")
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(training_plan.vintage_collector, "ARCHIVE_ROOT", source_root)

    result = training_plan.create_plan()

    assert result["counts"]["source_archive_status_counts"] == {"failed": 1}
    assert "failed_source_archives_present:1" in result["blockers"]


def test_training_plan_cli_prints_blocked_json_without_execution(tmp_path, monkeypatch, capsys):
    repository = tmp_path / "repo"
    candidate_root = repository / "data" / "wildfire_refresh" / "operational_candidates"
    candidate_root.mkdir(parents=True)
    monkeypatch.setattr(training_plan, "ROOT", repository)
    monkeypatch.setattr(training_plan, "CANDIDATE_ROOT", candidate_root)

    result = pipeline.main(["training-plan"])

    output = json.loads(capsys.readouterr().out)
    assert result == 0
    assert output["training_ready"] is False
    assert output["trainer_invoked"] is False
    assert output["provider_requests_performed"] is False
