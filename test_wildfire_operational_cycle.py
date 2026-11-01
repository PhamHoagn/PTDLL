from __future__ import annotations

import hashlib
import json
from argparse import Namespace
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path

import pytest

import wildfire_operational_cycle as cycle
import wildfire_operational_catalog as catalog


PAST = "2026-10-01T00:00:00Z"
NOW = datetime(2026, 10, 3, tzinfo=timezone.utc)


def _write_manifest(path: Path, payload: dict) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    path.write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def _source_fixture(root: Path, archive_id: str, *, status: str = "complete") -> str:
    return _write_manifest(
        root / "data" / "wildfire_refresh" / "operational_sources" / archive_id / "manifest.json",
        {
            "schema_version": 2,
            "archive_id": archive_id,
            "status": status,
            "created_at_utc": PAST,
            "target_end_exclusive_utc": PAST,
        },
    )


def test_pending_evidence_queue_retries_verified_snapshots_and_respects_exclusions(
    monkeypatch, tmp_path: Path,
):
    archive_root = tmp_path / "data" / "sources"
    for archive_id in ("vintage_a", "vintage_b"):
        (archive_root / archive_id).mkdir(parents=True)
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.vintage_collector, "ARCHIVE_ROOT", archive_root)
    monkeypatch.setattr(cycle.pipeline, "inspect_cycle", lambda archive_id: {
        "source_archive_integrity_verified": True,
        "candidate_integrity_verified": True,
        "outcome_snapshots": [{
            "snapshot_id": f"outcome_{archive_id}",
            "integrity_verified": True,
        }],
    })
    monkeypatch.setattr(cycle.pipeline.observation_evidence, "create_plan", lambda _a, _s: {
        "status": "ready_for_observation_evidence_materialization",
    })

    jobs = cycle._pending_evidence_jobs(excluded={("vintage_a", "outcome_vintage_a")})

    assert jobs == [{
        "archive_id": "vintage_b",
        "snapshot_id": "outcome_vintage_b",
        "status": "pending_evidence",
    }]


def test_evidence_stage_surfaces_write_side_effect_uncertainty(monkeypatch):
    class FailedWrite(RuntimeError):
        side_effects_may_have_occurred = True

    def fail_write(_archive_id, _snapshot_id):
        raise FailedWrite("local evidence write failed")

    monkeypatch.setattr(cycle.pipeline.observation_evidence, "execute", fail_write)

    result = cycle._evidence_stage({
        "archive_id": "vintage_a",
        "snapshot_id": "outcome_a",
    }, execute=True)

    assert result["status"] == "observation_evidence_failed"
    assert result["writes_or_network_requests_performed"] is True
    assert result["trainer_invoked"] is False
    assert result["training_ready"] is False


def test_catalog_source_page_is_bounded_and_revalidates_manifests(monkeypatch, tmp_path: Path):
    source_root = tmp_path / "data" / "wildfire_refresh" / "operational_sources"
    hashes = {}
    for index in range(3):
        archive_id = f"vintage_page_{index}"
        hashes[archive_id] = _source_fixture(tmp_path, archive_id)
    catalog.execute_backfill(root=tmp_path)
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.vintage_collector, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(cycle, "MAX_VIIRS_SOURCE_SCAN", 2)
    monkeypatch.setattr(cycle.viirs_archiver, "create_plan", lambda archive_id: {
        "archive_id": archive_id,
        "source_archive_manifest_sha256": hashes[archive_id],
        "target_end_exclusive_utc": PAST,
        "blockers": [],
    })

    due, scan = cycle._due_viirs_archives(NOW)

    assert [archive_id for archive_id, _plan in due] == ["vintage_page_0", "vintage_page_1"]
    assert scan["catalog_rows_scanned"] == 2
    assert scan["cursor_after"] == 2
    assert scan["epoch_after"] == 3
    assert scan["status"] == "ready"


def test_due_archive_cap_leaves_remaining_rows_ahead_of_cursor(monkeypatch, tmp_path: Path):
    source_root = tmp_path / "data" / "wildfire_refresh" / "operational_sources"
    hashes = {}
    for index in range(7):
        archive_id = f"vintage_cap_{index}"
        hashes[archive_id] = _source_fixture(tmp_path, archive_id)
    catalog.execute_backfill(root=tmp_path)
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.vintage_collector, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(cycle, "MAX_VIIRS_SOURCE_SCAN", 7)
    monkeypatch.setattr(cycle, "MAX_VIIRS_ARCHIVES_PER_CYCLE", 5)
    monkeypatch.setattr(cycle.viirs_archiver, "create_plan", lambda archive_id: {
        "source_archive_manifest_sha256": hashes[archive_id],
        "target_end_exclusive_utc": PAST,
        "blockers": [],
    })

    due, scan = cycle._due_viirs_archives(NOW)

    assert [archive_id for archive_id, _plan in due] == [
        "vintage_cap_0", "vintage_cap_1", "vintage_cap_2", "vintage_cap_3", "vintage_cap_4",
    ]
    assert scan["eligible_count"] == 7
    assert scan["deferred_count"] == 2
    assert scan["cursor_after"] == 5


def test_missing_or_stale_source_catalog_fails_closed(monkeypatch, tmp_path: Path):
    source_root = tmp_path / "data" / "wildfire_refresh" / "operational_sources"
    archive_id = "vintage_stale"
    _source_fixture(tmp_path, archive_id)
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.vintage_collector, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(cycle.viirs_archiver, "create_plan", lambda *_args: pytest.fail(
        "stale or missing catalog must not reach planning"
    ))

    missing_due, missing_scan = cycle._due_viirs_archives(NOW)
    assert missing_due == []
    assert missing_scan["status"] == "catalog_missing"
    assert missing_scan["blockers"] == ["viirs_catalog_missing"]
    assert not catalog.resolve_database_path(root=tmp_path).exists()

    catalog.execute_backfill(root=tmp_path)
    _source_fixture(tmp_path, archive_id, status="failed")
    stale_due, stale_scan = cycle._due_viirs_archives(NOW)

    assert stale_due == []
    assert stale_scan["status"] == "catalog_stale"
    assert stale_scan["blockers"] == ["viirs_catalog_stale_source"]
    assert stale_scan.get("cursor_after") is None


def test_snapshot_index_hash_mismatch_is_blocked(monkeypatch, tmp_path: Path):
    archive_id = "vintage_snapshot_stale"
    source_hash = _source_fixture(tmp_path, archive_id)
    snapshot_id = "viirs_snapshot_stale"
    snapshot_path = tmp_path / "data" / "wildfire_refresh" / "operational_viirs_swaths" / snapshot_id
    snapshot_manifest = {
        "schema_version": 1,
        "run_id": snapshot_id,
        "status": "inventory_complete",
        "created_at_utc": PAST,
        "source_plan": {
            "archive_id": archive_id,
            "source_archive_manifest_sha256": source_hash,
            "target_end_exclusive_utc": PAST,
        },
        "inventory_complete": True,
        "download_requested": False,
        "download_status": "not_requested",
    }
    manifest_path = snapshot_path / "manifest.json"
    _write_manifest(manifest_path, snapshot_manifest)
    catalog.execute_backfill(root=tmp_path)
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.viirs_archiver, "ARCHIVE_ROOT", snapshot_path.parent)
    monkeypatch.setattr(cycle.viirs_archiver, "_confined_archive_root", lambda: snapshot_path.parent)
    monkeypatch.setattr(cycle.viirs_archiver, "validate_existing_snapshot", lambda *_args: {
        "status": "inventory_complete",
    })

    snapshot_manifest["inventory_count"] = 99
    _write_manifest(manifest_path, snapshot_manifest)
    result = cycle._existing_viirs_snapshot(
        archive_id, source_hash, download_requested=False,
    )

    assert result is not None
    assert result["status"] == "viirs_catalog_stale_snapshot"


def test_viirs_dry_run_does_not_create_missing_catalog(monkeypatch, tmp_path: Path):
    source_root = tmp_path / "data" / "wildfire_refresh" / "operational_sources"
    _source_fixture(tmp_path, "vintage_dry_run")
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle.vintage_collector, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(cycle.viirs_archiver, "create_plan", lambda *_args: pytest.fail(
        "a missing catalog must fail closed before source planning"
    ))
    args = Namespace(
        execute=False,
        download_viirs=False,
        viirs_max_total_bytes=cycle.viirs_archiver.DEFAULT_MAX_TOTAL_BYTES,
    )

    result = cycle._viirs_stage(args, now_utc=NOW)

    assert result["status"] == "dry_run"
    assert "viirs_catalog_missing" in result["blockers"]
    assert result["catalog_cursor_commit"]["status"] == "not_available"
    assert not catalog.resolve_database_path(root=tmp_path).exists()


def test_execute_commits_cursor_only_after_audit_and_saves_outcome(monkeypatch, tmp_path: Path):
    events: list[tuple[str, str | None]] = []
    result = {
        "cycle_id": "cycle_catalog_order",
        "status": "complete",
        "writes_or_network_requests_performed": False,
        "viirs_archives": {
            "catalog_cursor_commit": {
                "status": "pending", "cursor_after": 2, "epoch_after": 4,
            },
        },
    }
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle, "CYCLE_ROOT", tmp_path / "cycles")
    monkeypatch.setattr(cycle, "_cycle_lock", nullcontext)
    monkeypatch.setattr(cycle, "_run_cycle", lambda *_args, **_kwargs: result)
    monkeypatch.setattr(cycle, "_save_result", lambda value: (
        events.append(("save", value["viirs_archives"]["catalog_cursor_commit"]["status"]))
        or tmp_path / "cycle.json"
    ))
    monkeypatch.setattr(cycle.operational_catalog, "commit_worker_cursor", lambda *args, **kwargs: (
        events.append(("commit", None))
    ))

    exit_code = cycle.main(["--execute"])

    assert exit_code == 0
    assert events == [("save", "pending"), ("commit", None), ("save", "committed")]


def test_source_catalog_registration_failure_keeps_collection_side_effects(monkeypatch):
    monkeypatch.setattr(cycle, "_scheduled_times", lambda _args, _now: ("issue", "run"))
    monkeypatch.setattr(cycle, "_due_archives", lambda _now: [])
    monkeypatch.setattr(cycle, "_pending_evidence_jobs", lambda *, excluded: [])
    monkeypatch.setattr(cycle, "_viirs_stage", lambda *_args, **_kwargs: {
        "status": "not_due", "records": [], "blockers": [],
        "writes_or_network_requests_performed": False,
    })
    monkeypatch.setattr(cycle, "_find_existing_collection", lambda *_args, **_kwargs: {
        "status": "source_catalog_registration_failed",
        "writes_or_network_requests_performed": True,
    })
    monkeypatch.setattr(cycle, "_training_plan_summary", lambda **_kwargs: {
        "status": "blocked", "trainer_invoked": False,
        "provider_requests_performed": False, "writes_performed": False,
    })

    result = cycle._run_cycle(
        Namespace(
            execute=True, gold_run_id="gold_fixture", forecast_hours=72,
            issue_time_utc=None, run_time_utc=None, issue_lead_minutes=90,
            model_run_delay_hours=8,
        ),
        now_utc=NOW,
        activity={"may_have_occurred": False},
    )

    assert result["status"] == "partial"
    assert result["writes_or_network_requests_performed"] is True


def test_failed_new_evidence_is_excluded_from_same_cycle_retry(monkeypatch):
    class FailedWrite(RuntimeError):
        side_effects_may_have_occurred = True

    monkeypatch.setattr(cycle, "_scheduled_times", lambda _args, _now: ("issue", "run"))
    monkeypatch.setattr(cycle, "_due_archives", lambda _now: [("vintage_a", {})])
    monkeypatch.setattr(cycle.pipeline, "capture_outcomes", lambda _args: {
        "status": "complete",
        "snapshot_id": "outcome_a",
        "writes_or_network_requests_performed": True,
    })
    monkeypatch.setattr(cycle.pipeline.observation_evidence, "execute", lambda *_args: (
        (_ for _ in ()).throw(FailedWrite("partial evidence write"))
    ))
    excluded_snapshots: list[set[tuple[str, str]]] = []
    monkeypatch.setattr(cycle, "_pending_evidence_jobs", lambda *, excluded: (
        excluded_snapshots.append(excluded) or []
    ))
    monkeypatch.setattr(cycle, "_find_existing_collection", lambda *_args, **_kwargs: {
        "status": "existing_archive_reused",
        "writes_or_network_requests_performed": False,
    })

    result = cycle._run_cycle(
        Namespace(
            execute=True,
            gold_run_id="gold_fixture",
            forecast_hours=72,
            issue_time_utc=None,
            run_time_utc=None,
            issue_lead_minutes=90,
            model_run_delay_hours=8,
        ),
        now_utc=datetime(2026, 11, 1, tzinfo=timezone.utc),
    )

    assert excluded_snapshots == [{("vintage_a", "outcome_a")}]
    assert result["status"] == "partial"
    assert result["observation_evidence"] == []
    assert result["writes_or_network_requests_performed"] is True


def test_cycle_training_summary_never_trains_when_preflight_blocked(monkeypatch):
    import train_operational_wildfire_model as trainer

    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "blocked", "training_ready": False,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "blockers": ["no_complete_settled_label_bundle"],
    })
    monkeypatch.setattr(trainer, "train", lambda *_args, **_kwargs: (
        (_ for _ in ()).throw(AssertionError("trainer must remain gated"))
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert result["status"] == "blocked"
    assert result["trainer_invoked"] is False
    assert result["writes_performed"] is False


def test_cycle_auto_train_rejects_ready_status_with_false_readiness(monkeypatch):
    import train_operational_wildfire_model as trainer

    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "ready", "training_ready": False,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "blockers": [],
    })
    monkeypatch.setattr(trainer, "train", lambda *_args, **_kwargs: (
        (_ for _ in ()).throw(AssertionError("inconsistent plan must not train"))
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert result["status"] == "contract_violation"
    assert result["planner_training_ready"] is False
    assert result["trainer_invoked"] is False


def test_cycle_maps_train_time_block_to_review_required(monkeypatch, tmp_path):
    import train_operational_wildfire_model as trainer

    bundle_path = tmp_path / "labels" / "bundle_a"
    bundle_path.mkdir(parents=True)
    monkeypatch.setattr(trainer, "LABEL_BUNDLE_ROOT", bundle_path.parent)
    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "ready", "training_ready": True,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "label_bundle_path": str(bundle_path),
        "label_bundle_discovery": {
            "status": "found", "bundle_id": "bundle_a",
            "bundle_path": str(bundle_path.resolve()),
        },
        "blockers": [],
    })
    monkeypatch.setattr(trainer, "train", lambda _path: trainer.TrainingRunResult(
        "review_required", tmp_path / "model", "a" * 64, False,
        blocker="policy_changed_after_preflight",
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert result["status"] == "review_required"
    assert result["planner_training_ready"] is False
    assert result["trainer_invoked"] is False
    assert result["writes_performed"] is False
    assert result["blockers"] == ["policy_changed_after_preflight"]


def test_cycle_auto_train_runs_once_only_after_ready_preflight(monkeypatch, tmp_path):
    import train_operational_wildfire_model as trainer

    bundle_path = tmp_path / "settled_labels" / "bundle_a"
    bundle_path.mkdir(parents=True)
    monkeypatch.setattr(trainer, "LABEL_BUNDLE_ROOT", bundle_path.parent)
    calls = []
    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "ready", "training_ready": True,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "label_bundle_path": str(bundle_path),
        "label_bundle_discovery": {
            "status": "found", "bundle_id": "bundle_a",
            "bundle_path": str(bundle_path.resolve()),
        },
        "prospective_training": {"status": "ready"},
        "blockers": [],
    })
    monkeypatch.setattr(trainer, "train", lambda path: (
        calls.append(path) or trainer.TrainingRunResult(
            "complete", tmp_path / "model", "a" * 64, True,
            trainer_invoked=True,
        )
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert calls == [Path(bundle_path)]
    assert result["status"] == "complete"
    assert result["trainer_invoked"] is True
    assert result["writes_performed"] is True


def test_cycle_does_not_refit_bundle_already_trained(monkeypatch):
    import train_operational_wildfire_model as trainer

    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "already_trained", "training_ready": True,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "blockers": [],
    })
    monkeypatch.setattr(trainer, "train", lambda *_args, **_kwargs: (
        (_ for _ in ()).throw(AssertionError("completed generation must not refit"))
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert result["status"] == "already_trained"
    assert result["trainer_invoked"] is False


def test_cycle_auto_train_rejects_bundle_path_outside_discovery_root(
    monkeypatch, tmp_path,
):
    import train_operational_wildfire_model as trainer

    label_root = tmp_path / "labels"
    label_root.mkdir()
    outside_bundle = tmp_path / "outside" / "bundle_a"
    outside_bundle.mkdir(parents=True)
    monkeypatch.setattr(trainer, "LABEL_BUNDLE_ROOT", label_root)
    monkeypatch.setattr(cycle.pipeline, "create_training_plan", lambda: {
        "status": "ready", "training_ready": True,
        "trainer_invoked": False, "writes_performed": False,
        "provider_requests_performed": False,
        "label_bundle_path": str(outside_bundle),
        "label_bundle_discovery": {
            "status": "found", "bundle_id": "bundle_a",
            "bundle_path": str(outside_bundle.resolve()),
        },
        "blockers": [],
    })
    monkeypatch.setattr(trainer, "train", lambda *_args, **_kwargs: (
        (_ for _ in ()).throw(AssertionError("outside bundle must not train"))
    ))

    result = cycle._training_plan_summary(auto_train=True)

    assert result["status"] == "review_required"
    assert result["trainer_invoked"] is False
    assert result["writes_performed"] is False


def test_auto_train_cli_requires_execute(capsys):
    assert cycle.main(["--auto-train"]) == 1
    assert "auto_train_requires_execute" in capsys.readouterr().out
