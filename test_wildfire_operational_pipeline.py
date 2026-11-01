"""Offline checks for the staged prospective pipeline coordinator."""

import hashlib
import json
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import wildfire_operational_pipeline as pipeline
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    candidate_contract_fields,
)


def _write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def _file_record(path: Path, relative_path: str) -> dict:
    body = path.read_bytes()
    return {"path": relative_path, "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}


def _collect_args(*, execute: bool, issue_time: str | None = None) -> Namespace:
    future = datetime.now(timezone.utc) + timedelta(days=2)
    future = future.replace(minute=0, second=0, microsecond=0)
    return Namespace(
        gold_run_id="gold_fixture",
        issue_time_utc=issue_time or future.isoformat(),
        run_time_utc=(future - timedelta(hours=6)).isoformat(),
        forecast_hours=72,
        execute=execute,
    )


def test_collect_dry_run_only_plans(monkeypatch):
    monkeypatch.setattr(pipeline.vintage_collector, "create_plan", lambda _args: {
        "status": "dry_run", "writes_or_network_requests_performed": False,
    })
    monkeypatch.setattr(
        pipeline.vintage_collector, "execute",
        lambda _args: (_ for _ in ()).throw(AssertionError("execute must stay off")),
    )

    result = pipeline.collect(_collect_args(execute=False))

    assert result["status"] == "dry_run"
    assert result["training_ready"] is False
    assert result["writes_or_network_requests_performed"] is False


def test_collect_builds_candidate_only_after_asof_ready_source(monkeypatch, tmp_path):
    archive_id = "vintage_fixture"
    monkeypatch.setattr(pipeline.vintage_collector, "create_plan", lambda _args: {"status": "dry_run"})
    monkeypatch.setattr(pipeline.vintage_collector, "execute", lambda _args: {
        "status": "complete",
        "archive_id": archive_id,
        "training_ready": False,
        "weather_input_locally_complete_and_received_by_issue_time": True,
    })

    candidate_dir = tmp_path / archive_id
    candidate_file = candidate_dir / "candidate.parquet"

    def write_candidate(received_id):
        assert received_id == archive_id
        candidate_file.parent.mkdir(parents=True)
        candidate_file.write_bytes(b"candidate")
        _write_json(candidate_dir / "manifest.json", {
            "schema_version": 1,
            **candidate_contract_fields(),
            "candidate_id": archive_id,
            "status": "candidate_only",
            "training_ready": False,
            "weather": {
                "response_received_at_utc": "2026-01-01T00:00:00+00:00",
                "response_received_by_issue_time": True,
                "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
            },
            "label": {"label_detection_any": None},
            "row_count": 4,
            "artifacts": [_file_record(candidate_file, "candidate.parquet")],
        })
        return candidate_dir

    monkeypatch.setattr(pipeline.candidate_builder, "write_candidate", write_candidate)
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "awaiting_outcome_archive", "candidate_integrity_verified": True,
    })

    result = pipeline.collect(_collect_args(execute=True))

    assert result["status"] == "awaiting_outcome_archive"
    assert result["archive_id"] == archive_id
    assert result["candidate"]["row_count"] == 4
    assert result["candidate"]["training_ready"] is False
    assert result["training_ready"] is False


def test_collect_does_not_report_candidate_ready_without_verified_artifacts(monkeypatch, tmp_path):
    archive_id = "vintage_bad_candidate"
    monkeypatch.setattr(pipeline.vintage_collector, "create_plan", lambda _args: {"status": "dry_run"})
    monkeypatch.setattr(pipeline.vintage_collector, "execute", lambda _args: {
        "status": "complete", "archive_id": archive_id, "training_ready": False,
        "weather_input_locally_complete_and_received_by_issue_time": True,
    })
    candidate_dir = tmp_path / archive_id

    def write_candidate(_archive_id):
        _write_json(candidate_dir / "manifest.json", {
            "schema_version": 1,
            **candidate_contract_fields(),
            "candidate_id": archive_id, "status": "candidate_only", "training_ready": False,
            "weather": {
                "response_received_at_utc": "2026-01-01T00:00:00+00:00",
                "response_received_by_issue_time": True,
                "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
            },
            "label": {"label_detection_any": None}, "row_count": 1, "artifacts": [],
        })
        return candidate_dir

    monkeypatch.setattr(pipeline.candidate_builder, "write_candidate", write_candidate)
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "candidate_missing_or_invalid", "candidate_integrity_verified": False,
    })

    result = pipeline.collect(_collect_args(execute=True))

    assert result["status"] == "candidate_build_failed"
    assert result["candidate_error"] == "ValueError:operational_candidate_integrity_verification_failed"
    assert result["training_ready"] is False


def test_collect_does_not_build_candidate_when_source_is_not_asof_ready(monkeypatch):
    monkeypatch.setattr(pipeline.vintage_collector, "create_plan", lambda _args: {"status": "dry_run"})
    monkeypatch.setattr(pipeline.vintage_collector, "execute", lambda _args: {
        "status": "complete",
        "archive_id": "vintage_late",
        "training_ready": False,
        "weather_input_locally_complete_and_received_by_issue_time": False,
    })
    monkeypatch.setattr(
        pipeline.candidate_builder, "write_candidate",
        lambda _archive_id: (_ for _ in ()).throw(AssertionError("candidate must stay off")),
    )

    result = pipeline.collect(_collect_args(execute=True))

    assert result["status"] == "source_complete_candidate_blocked_by_readiness"
    assert result["candidate"] == "skipped"
    assert result["training_ready"] is False


def test_collect_past_issue_time_stops_before_external_work(monkeypatch):
    past = datetime.now(timezone.utc) - timedelta(days=1)
    monkeypatch.setattr(pipeline.vintage_collector, "create_plan", lambda _args: {"status": "dry_run"})
    monkeypatch.setattr(
        pipeline.vintage_collector, "execute",
        lambda _args: (_ for _ in ()).throw(AssertionError("collector must stay off")),
    )

    with pytest.raises(pipeline.PipelineExecutionError) as error:
        pipeline.collect(_collect_args(execute=True, issue_time=past.isoformat()))

    assert str(error.value) == "collection_must_start_before_issue_time"
    assert error.value.side_effects_may_have_occurred is False


def test_outcomes_do_not_repeat_snapshot_without_explicit_optin(monkeypatch):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "awaiting_label_maturity", "archive_id": "vintage_fixture",
        "outcome_snapshots": [{"snapshot_id": "outcome_fixture", "integrity_verified": True}],
    })
    monkeypatch.setattr(
        pipeline.outcome_archiver, "execute",
        lambda _archive_id: (_ for _ in ()).throw(AssertionError("duplicate API request")),
    )
    args = Namespace(archive_id="vintage_fixture", execute=True, allow_additional_snapshot=False)

    result = pipeline.capture_outcomes(args)

    assert result["status"] == "existing_outcome_snapshot_found"
    assert result["training_ready"] is False
    assert result["writes_or_network_requests_performed"] is False


def test_outcome_lifecycle_gate_stops_before_external_work(monkeypatch):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "source_archive_incomplete_or_invalid", "archive_id": "vintage_fixture",
    })
    monkeypatch.setattr(
        pipeline.outcome_archiver, "execute",
        lambda _archive_id: (_ for _ in ()).throw(AssertionError("outcomes API must stay off")),
    )

    with pytest.raises(pipeline.PipelineExecutionError) as error:
        pipeline.capture_outcomes(Namespace(
            archive_id="vintage_fixture", execute=True, allow_additional_snapshot=False
        ))

    assert str(error.value) == "outcome_capture_requires_valid_source_and_candidate"
    assert error.value.side_effects_may_have_occurred is False


def test_outcomes_window_gate_stops_before_external_work(monkeypatch):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "awaiting_outcome_archive", "archive_id": "vintage_fixture",
    })
    monkeypatch.setattr(pipeline.outcome_archiver, "create_plan", lambda _archive_id: {
        "target_end_exclusive_utc": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
        "map_key_present_in_dotenv": True,
    })
    monkeypatch.setattr(
        pipeline.outcome_archiver, "execute",
        lambda _archive_id: (_ for _ in ()).throw(AssertionError("outcomes API must stay off")),
    )

    with pytest.raises(pipeline.PipelineExecutionError) as error:
        pipeline.capture_outcomes(Namespace(
            archive_id="vintage_fixture", execute=True, allow_additional_snapshot=False
        ))

    assert str(error.value) == "outcome_window_not_finished"
    assert error.value.side_effects_may_have_occurred is False


def test_outcome_execution_keeps_training_and_label_gates_closed(monkeypatch):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "awaiting_outcome_archive", "archive_id": "vintage_fixture",
    })
    monkeypatch.setattr(pipeline.outcome_archiver, "create_plan", lambda _archive_id: {
        "target_end_exclusive_utc": (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
        "map_key_present_in_dotenv": True,
    })
    monkeypatch.setattr(pipeline.outcome_archiver, "execute", lambda _archive_id: {
        "status": "complete", "snapshot_id": "outcome_fixture",
        "training_ready": False, "labels_assigned": False,
    })
    args = Namespace(archive_id="vintage_fixture", execute=True, allow_additional_snapshot=False)

    result = pipeline.capture_outcomes(args)

    assert result["pipeline_status"] == "awaiting_label_maturity"
    assert result["training_ready"] is False
    assert result["labels_assigned"] is False
    assert result["writes_or_network_requests_performed"] is True


def test_outcome_failure_preserves_underlying_failure_details(monkeypatch):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "awaiting_outcome_archive", "archive_id": "vintage_fixture",
    })
    monkeypatch.setattr(pipeline.outcome_archiver, "create_plan", lambda _archive_id: {
        "target_end_exclusive_utc": (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
        "map_key_present_in_dotenv": True,
    })
    monkeypatch.setattr(pipeline.outcome_archiver, "execute", lambda _archive_id: {
        "status": "failed", "error": "RuntimeError:provider_response_invalid", "training_ready": False,
    })

    result = pipeline.capture_outcomes(Namespace(
        archive_id="vintage_fixture", execute=True, allow_additional_snapshot=False
    ))

    assert result["status"] == "outcome_capture_failed"
    assert result["outcome"]["error"] == "RuntimeError:provider_response_invalid"
    assert result["labels_assigned"] is False
    assert result["training_ready"] is False


def test_status_verifies_linked_manifests_and_remains_not_training_ready(monkeypatch, tmp_path):
    archive_id = "vintage_fixture"
    source_root = tmp_path / "sources"
    candidate_root = tmp_path / "candidates"
    outcome_root = tmp_path / "outcomes"
    monkeypatch.setattr(pipeline.vintage_collector, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(pipeline.candidate_builder, "CANDIDATE_ROOT", candidate_root)
    monkeypatch.setattr(pipeline.outcome_archiver, "OUTCOME_ROOT", outcome_root)
    availability_root = tmp_path / "availability_checks"
    monkeypatch.setattr(pipeline.outcome_archiver, "AVAILABILITY_CHECK_ROOT", availability_root)
    monkeypatch.setattr(pipeline, "ROOT", tmp_path)
    issue_time = "2026-01-01T00:00:00+00:00"
    target_end = "2026-01-02T00:00:00+00:00"

    gold_dir = tmp_path / "data" / "wildfire_risk" / "gold_fixture"
    gold_points = gold_dir / "silver" / "era5_daily.parquet"
    gold_grid = gold_dir / "gold" / "grid_5000m.parquet"
    gold_points.parent.mkdir(parents=True)
    gold_grid.parent.mkdir(parents=True)
    gold_points.write_bytes(b"weather reference")
    gold_grid.write_bytes(b"grid reference")
    gold_manifest_path = gold_dir / "manifest.json"
    _write_json(gold_manifest_path, {
        "status": "complete", "run_id": "gold_fixture",
        "outputs": [
            {
                "name": gold_points.relative_to(tmp_path).as_posix(),
                "sha256": hashlib.sha256(gold_points.read_bytes()).hexdigest(),
                "bytes": gold_points.stat().st_size,
            },
            {
                "name": gold_grid.relative_to(tmp_path).as_posix(),
                "sha256": hashlib.sha256(gold_grid.read_bytes()).hexdigest(),
                "bytes": gold_grid.stat().st_size,
            },
        ],
    })
    gold_manifest_sha256 = hashlib.sha256(gold_manifest_path.read_bytes()).hexdigest()
    gold_grid_sha256 = hashlib.sha256(gold_grid.read_bytes()).hexdigest()
    gold_points_sha256 = hashlib.sha256(gold_points.read_bytes()).hexdigest()

    source_dir = source_root / archive_id
    source_file = source_dir / "bronze" / "response.json"
    source_file.parent.mkdir(parents=True)
    source_file.write_bytes(b"weather")
    normalized_weather = source_dir / "silver" / "weather_hourly.parquet"
    normalized_weather.parent.mkdir(parents=True)
    normalized_weather.write_bytes(b"normalized weather")
    weather_raw = source_dir / "bronze" / "openmeteo_single_run.json"
    weather_raw.write_bytes(b"raw weather response")
    firms_raw = source_dir / "bronze" / "firms_data_availability.csv"
    firms_raw.write_bytes(b"dataset,min_date,max_date\n")
    weather_record = _file_record(weather_raw, "bronze/openmeteo_single_run.json")
    firms_record = _file_record(firms_raw, "bronze/firms_data_availability.csv")
    source_manifest_path = source_dir / "manifest.json"
    _write_json(source_manifest_path, {
        "schema_version": 2, "archive_id": archive_id, "status": "complete",
        "training_ready": False,
        "issue_time_utc": issue_time,
        "target_end_exclusive_utc": target_end,
        "gold_reference": {
            "gold_run_id": "gold_fixture", "gold_manifest_sha256": gold_manifest_sha256,
            "grid_path": "data/wildfire_risk/gold_fixture/gold/grid_5000m.parquet",
            "grid_sha256": gold_grid_sha256,
            "weather_points_path": r"data\wildfire_risk\gold_fixture\silver\era5_daily.parquet",
            "weather_points_sha256": gold_points_sha256,
        },
        "weather": {
            "response_path": weather_record["path"], "response_sha256": weather_record["sha256"],
            "response_bytes": weather_record["bytes"],
        },
        "firms_availability": {
            "response_path": firms_record["path"], "response_sha256": firms_record["sha256"],
            "response_bytes": firms_record["bytes"],
        },
        "artifacts": [
            _file_record(source_file, "bronze/response.json"),
            _file_record(normalized_weather, "silver/weather_hourly.parquet"),
        ],
    })
    source_manifest_sha256 = hashlib.sha256(source_manifest_path.read_bytes()).hexdigest()

    candidate_dir = candidate_root / archive_id
    candidate_file = candidate_dir / "candidate.parquet"
    candidate_file.parent.mkdir(parents=True)
    candidate_file.write_bytes(b"candidate")
    _write_json(candidate_dir / "manifest.json", {
        "schema_version": 1,
        **candidate_contract_fields(),
        "candidate_id": archive_id, "source_vintage_id": archive_id,
        "status": "candidate_only", "training_ready": False,
        "issue_time_utc": issue_time,
        "weather": {
            "response_received_at_utc": "2026-01-01T00:00:00+00:00",
            "response_received_by_issue_time": True,
            "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
        },
        "source_archive": {
            "archive_id": archive_id, "archive_manifest_sha256": source_manifest_sha256,
            "weather_response_sha256": weather_record["sha256"],
            "weather_hourly_sha256": hashlib.sha256(normalized_weather.read_bytes()).hexdigest(),
            "firms_availability_response_sha256": firms_record["sha256"],
        },
        "gold_reference": {
            "gold_run_id": "gold_fixture", "gold_manifest_sha256": gold_manifest_sha256,
            "gold_grid_sha256": gold_grid_sha256,
        },
        "row_count": 1,
        "label": {"label_detection_any": None},
        "artifacts": [{**_file_record(candidate_file, "candidate.parquet"), "rows": 1}],
    })

    outcome_dir = outcome_root / archive_id / "outcome_fixture"
    outcome_file = outcome_dir / "silver" / "observations.csv"
    outcome_file.parent.mkdir(parents=True)
    outcome_file.write_bytes(b"grid_id\ng1\n")
    artifact = _file_record(outcome_file, outcome_file.relative_to(tmp_path).as_posix())
    availability_body = (
        b"data_id,min_date,max_date\nVIIRS_NOAA20_SP,2025-01-01,2026-12-31\n"
    )
    availability_source_dir = availability_root / "availability_fixture"
    availability_source_dir.mkdir(parents=True)
    availability_source_file = availability_source_dir / "response.csv"
    availability_source_file.write_bytes(availability_body)
    availability_source_artifact = _file_record(
        availability_source_file,
        availability_source_file.relative_to(tmp_path).as_posix(),
    )
    availability_manifest_path = availability_source_dir / "manifest.json"
    availability_observed_at = "2026-01-03T00:00:00+00:00"
    availability_check = {
        "status": "complete",
        "check_id": "availability_fixture",
        "product": pipeline.outcome_archiver.FIRMS_PRODUCT,
        "endpoint_template": pipeline.vintage_collector.FIRMS_AVAILABILITY_TEMPLATE,
        "observed_at_utc": availability_observed_at,
        "artifact": {
            "path": availability_source_file.name,
            "sha256": availability_source_artifact["sha256"],
            "bytes": availability_source_artifact["bytes"],
        },
        "datasets": pipeline.vintage_collector.parse_availability(availability_body),
    }
    _write_json(availability_manifest_path, availability_check)
    availability_copy = outcome_dir / "bronze" / "firms_availability.csv"
    availability_copy.parent.mkdir(parents=True)
    availability_copy.write_bytes(availability_body)
    availability_copy_record = _file_record(
        availability_copy, availability_copy.relative_to(tmp_path).as_posix()
    )
    availability_manifest_record = {
        "check_id": "availability_fixture",
        "manifest_path": availability_manifest_path.relative_to(tmp_path).as_posix(),
        "manifest_sha256": hashlib.sha256(availability_manifest_path.read_bytes()).hexdigest(),
        "response_path": availability_copy_record["path"],
        "response_sha256": availability_copy_record["sha256"],
        "response_bytes": availability_copy_record["bytes"],
        "source_response_path": availability_source_file.relative_to(tmp_path).as_posix(),
        "observed_at_utc": availability_observed_at,
        "product_min_date": "2025-01-01",
        "product_max_date": "2026-12-31",
        "required_first_date": "2026-01-01",
        "required_last_date": "2026-01-01",
        "date_range_covers_target": True,
    }
    _write_json(outcome_dir / "manifest.json", {
        "archive_id": archive_id, "snapshot_id": "outcome_fixture", "status": "complete",
        "labels_assigned": False, "label_maturity_status": "unverified", "training_ready": False,
        "source_forecast_vintage": {
            "archive_id": archive_id, "manifest_sha256": source_manifest_sha256,
            "issue_time_utc": issue_time,
            "target_end_exclusive_utc": target_end,
            "gold_run_id": "gold_fixture",
            "gold_manifest_path": "data/wildfire_risk/gold_fixture/manifest.json",
            "gold_manifest_sha256": gold_manifest_sha256,
            "gold_grid_path": "data/wildfire_risk/gold_fixture/gold/grid_5000m.parquet",
            "gold_grid_sha256": gold_grid_sha256,
        },
        "standard_processing_availability": availability_manifest_record,
        "artifacts": [artifact, availability_copy_record],
    })

    result = pipeline.inspect_cycle(archive_id)

    assert result["status"] == "awaiting_label_maturity"
    assert result["source_archive_integrity_verified"] is True
    assert result["gold_reference_integrity_verified"] is True
    assert result["candidate_integrity_verified"] is True
    assert result["outcome_snapshots"][0]["integrity_verified"] is True
    assert result["training_ready"] is False

    candidate_manifest_path = candidate_dir / "manifest.json"
    gold_reference = json.loads(source_manifest_path.read_text(encoding="utf-8"))["gold_reference"]
    assert pipeline._verify_gold_reference(gold_reference)
    assert not pipeline._verify_gold_reference({})
    candidate_text = candidate_manifest_path.read_text(encoding="utf-8")
    candidate_manifest = json.loads(candidate_text)
    candidate_manifest["source_archive"]["archive_manifest_sha256"] = "wrong-source-hash"
    _write_json(candidate_manifest_path, candidate_manifest)
    mismatched_candidate = pipeline.inspect_cycle(archive_id)
    assert mismatched_candidate["status"] == "candidate_missing_or_invalid"
    candidate_manifest_path.write_text(candidate_text, encoding="utf-8")

    outcome_manifest_path = outcome_dir / "manifest.json"
    outcome_manifest = json.loads(outcome_manifest_path.read_text(encoding="utf-8"))
    outcome_manifest["source_forecast_vintage"]["manifest_sha256"] = "wrong-source-hash"
    _write_json(outcome_manifest_path, outcome_manifest)
    mismatched_outcome = pipeline.inspect_cycle(archive_id)
    assert mismatched_outcome["status"] == "awaiting_outcome_archive"
    assert mismatched_outcome["outcome_snapshots"][0]["integrity_verified"] is False
    outcome_manifest["source_forecast_vintage"]["manifest_sha256"] = source_manifest_sha256
    outcome_manifest["source_forecast_vintage"]["gold_run_id"] = "wrong_gold"
    _write_json(outcome_manifest_path, outcome_manifest)
    mismatched_gold_outcome = pipeline.inspect_cycle(archive_id)
    assert mismatched_gold_outcome["outcome_snapshots"][0]["integrity_verified"] is False

    weather_raw.write_bytes(b"tampered response")
    tampered = pipeline.inspect_cycle(archive_id)
    assert tampered["status"] == "source_archive_incomplete_or_invalid"
    assert tampered["source_archive_integrity_verified"] is False


def test_status_rejects_archive_path_traversal():
    try:
        pipeline.inspect_cycle("..")
    except ValueError as error:
        assert str(error) == "archive_id_invalid"
    else:
        raise AssertionError("path traversal archive ID was accepted")


def test_status_returns_nonzero_for_incomplete_cycle(monkeypatch, capsys):
    monkeypatch.setattr(pipeline, "inspect_cycle", lambda _archive_id: {
        "status": "source_archive_incomplete_or_invalid", "training_ready": False,
    })

    result = pipeline.main(["status", "--archive-id", "vintage_fixture"])

    assert result == 1
    assert '"status": "source_archive_incomplete_or_invalid"' in capsys.readouterr().out


def test_evidence_cli_reports_partial_local_write_side_effects(monkeypatch, capsys):
    class EvidenceWriteFailure(RuntimeError):
        side_effects_may_have_occurred = True

    def fail_write(_archive_id, _snapshot_id):
        raise EvidenceWriteFailure("partial local evidence write")

    monkeypatch.setattr(pipeline.observation_evidence, "execute", fail_write)

    result = pipeline.main([
        "evidence", "--archive-id", "vintage_fixture",
        "--snapshot-id", "outcome_fixture", "--execute",
    ])

    assert result == 1
    assert '"writes_or_network_requests_performed": true' in capsys.readouterr().out


def test_training_plan_uses_latest_bundle_and_trainer_preflight(monkeypatch, tmp_path):
    import plan_operational_training
    import train_operational_wildfire_model as trainer

    bundle_path = tmp_path / "settled_labels" / "bundle_01"
    monkeypatch.setattr(plan_operational_training, "create_plan", lambda _ids=None: {
        "status": "blocked", "training_ready": False,
        "blockers": ["source_readiness_diagnostic"],
    })
    monkeypatch.setattr(trainer, "discover_latest_label_bundle", lambda: {
        "status": "found", "bundle_id": "bundle_01",
        "bundle_path": str(bundle_path), "writes_performed": False,
        "provider_requests_performed": False, "trainer_invoked": False,
    })
    calls = []
    monkeypatch.setattr(trainer, "create_plan", lambda path: (
        calls.append(path) or {
            "status": "ready", "training_ready": True,
            "writes_performed": False, "provider_requests_performed": False,
            "trainer_invoked": False,
        }
    ))

    result = pipeline.create_training_plan()

    assert calls == [bundle_path]
    assert result["status"] == "ready"
    assert result["training_ready"] is True
    assert result["source_readiness"]["status"] == "blocked"
    assert result["source_readiness_role"].startswith("diagnostic_only")
    assert result["writes_performed"] is False
    assert result["provider_requests_performed"] is False
    assert result["trainer_invoked"] is False
