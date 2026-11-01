"""Structural tests for the explicit prospective holdout registry."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier

import pytest

import wildfire_holdout_registry as registry


UTC = timezone.utc


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _row(source: str, issue: str, grid: str = "cell_1") -> dict[str, str]:
    start = datetime.fromisoformat(issue.replace("Z", "+00:00"))
    end = start + timedelta(hours=24)
    return {
        "grid_id": grid,
        "issue_time_utc": issue,
        "source_vintage_id": source,
        "target_start_utc": issue,
        "target_end_exclusive_utc": end.isoformat().replace("+00:00", "Z"),
    }


def _lineage(*source_ids: str, tag: str = "v1") -> dict[str, dict[str, str]]:
    return {
        source_id: {
            "candidate_manifest_sha256": _hash(f"{tag}:{source_id}:candidate-manifest"),
            "candidate_artifact_sha256": _hash(f"{tag}:{source_id}:candidate-artifact"),
            "outcome_manifest_sha256": _hash(f"{tag}:{source_id}:outcome-manifest"),
            "outcome_artifact_set_sha256": registry.outcome_artifact_set_sha256([
                {
                    "path": f"{source_id}/outcome.csv",
                    "role": "firms-outcome",
                    "sha256": _hash(f"{tag}:{source_id}:outcome-artifact"),
                    "bytes": 128,
                },
            ]),
        }
        for source_id in source_ids
    }


def _identity(tag: str = "run") -> dict[str, str]:
    return {
        "generation_id": _hash(f"{tag}:generation"),
        "training_key": _hash(f"{tag}:training-key"),
        "policy_sha256": _hash(f"{tag}:policy"),
        "label_manifest_sha256": _hash(f"{tag}:labels"),
    }


def _init(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    registry.initialize_registry(path)


def _reserve(path: Path, identity: dict[str, str], rows: list[dict[str, str]],
             lineage: dict[str, dict[str, str]]) -> dict[str, str]:
    return registry.reserve_test_cohort(
        path,
        **identity,
        test_rows=rows,
        current_input_rows=rows,
        source_lineage=lineage,
    )


def test_missing_registry_is_read_only_and_fails_closed(tmp_path):
    path = tmp_path / "missing.sqlite3"
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.verify_registry(path)
    assert error.value.code == "registry_missing"
    assert not path.exists()
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.check_test_cohort(
            path,
            **_identity("missing-check"),
            test_rows=[_row("vintage-a", "2026-01-01T00:00:00Z")],
            current_input_rows=[_row("vintage-a", "2026-01-01T00:00:00Z")],
            source_lineage=_lineage("vintage-a"),
        )
    assert error.value.code == "registry_missing"
    assert not path.exists()


def test_initialization_is_explicit_and_never_overwrites(tmp_path):
    path = tmp_path / "registry.sqlite3"
    first = registry.initialize_registry(path)
    assert first["status"] == "initialized"
    before = path.read_bytes()
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.initialize_registry(path)
    assert error.value.code == "registry_already_exists"
    assert path.read_bytes() == before
    assert registry.verify_registry(path)["registry_id"] == first["registry_id"]


def test_same_grid_issue_from_distinct_vintages_has_distinct_registry_rows(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    first = _row("vintage-a", "2026-01-01T00:00:00Z")
    second = _row("vintage-b", "2026-01-01T00:00:00Z")
    result = registry.reserve_test_cohort(
        path,
        **_identity("same-issue-different-vintages"),
        test_rows=[first, second],
        current_input_rows=[first, second],
        source_lineage=_lineage("vintage-a", "vintage-b"),
    )
    assert result["status"] == "reserved"
    connection = sqlite3.connect(path)
    count = connection.execute("SELECT COUNT(*) FROM heldout_rows").fetchone()[0]
    connection.close()
    assert count == 2


def test_registry_rejects_non_24_hour_target_windows(tmp_path):
    row = _row("vintage-a", "2026-01-01T00:00:00Z")
    row["target_end_exclusive_utc"] = "2026-01-01T01:00:00Z"
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.cohort_sha256([row], _lineage("vintage-a"))
    assert error.value.code == "target_window_must_be_24_hours"


def test_same_name_noop_trigger_does_not_pass_schema_verification(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    connection = sqlite3.connect(path)
    connection.execute("DROP TRIGGER reservations_update_forbidden")
    connection.execute(
        "CREATE TRIGGER reservations_update_forbidden "
        "BEFORE UPDATE ON reservations BEGIN SELECT 1; END"
    )
    connection.commit()
    connection.close()
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.verify_registry(path)
    assert error.value.code == "registry_schema_definition_mismatch"


def test_corrupt_registry_fails_closed(tmp_path):
    path = tmp_path / "corrupt.sqlite3"
    path.write_bytes(b"not a sqlite database")
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.verify_registry(path)
    assert error.value.code == "registry_corrupt_or_unreadable"
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.check_test_cohort(
            path,
            **_identity("corrupt-check"),
            test_rows=[_row("vintage-a", "2026-01-01T00:00:00Z")],
            current_input_rows=[_row("vintage-a", "2026-01-01T00:00:00Z")],
            source_lineage=_lineage("vintage-a"),
        )
    assert error.value.code == "registry_corrupt_or_unreadable"


def test_wrong_schema_version_fails_closed(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    connection = sqlite3.connect(path)
    connection.execute("DROP TRIGGER registry_meta_update_forbidden")
    connection.execute(
        "UPDATE registry_meta SET meta_value='999' WHERE meta_key='schema_version'"
    )
    connection.commit()
    connection.close()
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.verify_registry(path)
    assert error.value.code == "registry_schema_version_unsupported"


def test_reservation_stores_only_test_cohort_and_is_append_only(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity()
    # This candidate vintage has rows, but every label is unknown or purged,
    # so it has no row in the current settled-label input.
    lineage = _lineage("train-vintage", "test-vintage", "unknown-only-vintage")
    train = _row("train-vintage", "2026-01-01T00:00:00Z")
    test = _row("test-vintage", "2026-02-01T00:00:00Z")
    result = registry.reserve_test_cohort(
        path,
        **identity,
        test_rows=[test],
        current_input_rows=[train, test],
        source_lineage=lineage,
    )
    assert result["status"] == "reserved"
    connection = sqlite3.connect(path)
    assert connection.execute("SELECT COUNT(*) FROM heldout_rows").fetchone()[0] == 1
    assert connection.execute(
        "SELECT source_vintage_id FROM heldout_sources"
    ).fetchone()[0] == "test-vintage"
    with pytest.raises(sqlite3.IntegrityError):
        connection.execute("DELETE FROM heldout_rows")
    connection.close()
    assert registry.verify_registry(path)["status"] == "valid"


def test_check_test_cohort_is_strictly_read_only(tmp_path, monkeypatch):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("readonly-check")
    rows = [_row("vintage-a", "2026-01-01T00:00:00Z")]
    lineage = _lineage("vintage-a")
    before_bytes = path.read_bytes()
    before_mtime = path.stat().st_mtime_ns
    connection = sqlite3.connect(path)
    before_counts = (
        connection.execute("SELECT COUNT(*) FROM reservations").fetchone()[0],
        connection.execute("SELECT COUNT(*) FROM heldout_rows").fetchone()[0],
        connection.execute("SELECT COUNT(*) FROM registry_events").fetchone()[0],
    )
    connection.close()

    original_connect = sqlite3.connect
    modes: list[str] = []

    def read_only_connect(database, *args, **kwargs):
        assert kwargs.get("uri") is True
        assert "?mode=ro" in str(database)
        modes.append(str(database))
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(registry.sqlite3, "connect", read_only_connect)
    result = registry.check_test_cohort(
        path,
        **identity,
        test_rows=rows,
        current_input_rows=rows,
        source_lineage=lineage,
    )
    assert result["status"] == "eligible"
    assert result["writes_performed"] is False
    assert modes and all("?mode=ro" in mode for mode in modes)
    monkeypatch.undo()

    assert path.read_bytes() == before_bytes
    assert path.stat().st_mtime_ns == before_mtime
    connection = sqlite3.connect(path)
    after_counts = (
        connection.execute("SELECT COUNT(*) FROM reservations").fetchone()[0],
        connection.execute("SELECT COUNT(*) FROM heldout_rows").fetchone()[0],
        connection.execute("SELECT COUNT(*) FROM registry_events").fetchone()[0],
    )
    connection.close()
    assert after_counts == before_counts


def test_changed_vintage_id_cannot_reuse_a_prior_source_hash(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    old_id = _identity("old")
    old_lineage = _lineage("test-old")
    _reserve(path, old_id, [_row("test-old", "2026-01-01T00:00:00Z")], old_lineage)

    new_id = _identity("new")
    incoming_lineage = _lineage("renamed-test", tag="new")
    incoming_lineage["renamed-test"]["outcome_artifact_set_sha256"] = old_lineage[
        "test-old"
    ]["outcome_artifact_set_sha256"]
    with pytest.raises(registry.HoldoutRegistryError) as error:
        _reserve(path, new_id, [_row("renamed-test", "2026-02-01T00:00:00Z")],
                 incoming_lineage)
    assert error.value.status == "review_required"
    assert error.value.code == "heldout_source_or_hash_reuse"


def test_outcome_artifact_set_digest_is_order_independent_and_bound(tmp_path):
    first = [
        {"path": "outcomes/a.csv", "role": "firms-raw", "sha256": _hash("a")},
        {"path": "outcomes/b.parquet", "role": "events-filtered", "sha256": _hash("b")},
    ]
    reordered = list(reversed(first))
    changed = [dict(first[0]), dict(first[1], path="outcomes/c.parquet")]
    assert registry.outcome_artifact_set_sha256(first) == registry.outcome_artifact_set_sha256(
        reordered
    )
    assert registry.outcome_artifact_set_sha256(first) != registry.outcome_artifact_set_sha256(
        changed
    )


def test_source_vintage_id_cannot_be_reused_with_new_hashes(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    _reserve(path, _identity("old"), [_row("same-vintage", "2026-01-01T00:00:00Z")],
             _lineage("same-vintage"))
    with pytest.raises(registry.HoldoutRegistryError) as error:
        _reserve(path, _identity("new"),
                 [_row("same-vintage", "2026-02-01T00:00:00Z")],
                 _lineage("same-vintage", tag="new"))
    assert error.value.code == "heldout_source_or_hash_reuse"


def test_region_wide_overlapping_windows_are_rejected_even_on_another_grid(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    _reserve(path, _identity("first"),
             [_row("old-vintage", "2026-01-01T00:00:00Z", grid="cell_1")],
             _lineage("old-vintage"))
    # Different grid, but this candidate window overlaps the previous
    # region-wide heldout window and therefore must not be used in any split.
    with pytest.raises(registry.HoldoutRegistryError) as error:
        _reserve(path, _identity("second"),
                 [_row("new-vintage", "2026-01-01T12:00:00Z", grid="cell_2")],
                 _lineage("new-vintage", tag="new"))
    assert error.value.code == "heldout_region_target_window_overlap"


def test_previous_test_window_cannot_move_into_train_partition(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    _reserve(path, _identity("previous-test"),
             [_row("old-test-vintage", "2026-01-01T00:00:00Z")],
             _lineage("old-test-vintage"))

    later_train = _row("new-train-vintage", "2026-01-01T12:00:00Z", grid="other-cell")
    later_test = _row("new-test-vintage", "2026-04-01T00:00:00Z")
    lineage = _lineage("new-train-vintage", "new-test-vintage", tag="new-generation")
    preflight = registry.check_test_cohort(
        path,
        **_identity("new-generation"),
        test_rows=[later_test],
        current_input_rows=[later_train, later_test],
        source_lineage=lineage,
    )
    assert preflight["status"] == "review_required"
    assert preflight["blocker"] == "heldout_region_target_window_overlap"
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.reserve_test_cohort(
            path,
            **_identity("new-generation"),
            test_rows=[later_test],
            current_input_rows=[later_train, later_test],
            source_lineage=lineage,
        )
    assert error.value.code == "heldout_region_target_window_overlap"


def test_same_generation_different_key_and_reserved_retry_require_review(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("same-generation")
    rows = [_row("vintage-a", "2026-01-01T00:00:00Z")]
    lineage = _lineage("vintage-a")
    _reserve(path, identity, rows, lineage)

    changed_key = dict(identity, training_key=_hash("different-training-key"))
    with pytest.raises(registry.HoldoutRegistryError) as error:
        _reserve(path, changed_key, rows, lineage)
    assert error.value.code == "generation_id_key_conflict"

    with pytest.raises(registry.HoldoutRegistryError) as error:
        _reserve(path, identity, rows, lineage)
    assert error.value.code == "reservation_exists_review_required"


def _write_final_manifest(
    model_root: Path, identity: dict[str, str], cohort_sha: str,
) -> Path:
    run_id = f"operational_wildfire_{identity['training_key']}"
    run_dir = model_root / run_id
    run_dir.mkdir(parents=True)
    artifact_bytes = {
        "selection_locked_before_test.json": json.dumps({
            "training_key": identity["training_key"],
            "evaluation_generation_id": identity["generation_id"],
            "holdout_cohort_sha256": cohort_sha,
            "policy_sha256": identity["policy_sha256"],
            "written_before_test_scoring": True,
        }, sort_keys=True).encode("utf-8"),
        "heldout_test.parquet": b"structural held-out artifact",
        "model.joblib": b"structural model artifact",
        "report.json": json.dumps({
            "training_key": identity["training_key"],
            "evaluation_generation_id": identity["generation_id"],
            "holdout_cohort_sha256": cohort_sha,
            "policy_sha256": identity["policy_sha256"],
        }, sort_keys=True).encode("utf-8"),
    }
    for name, content in artifact_bytes.items():
        (run_dir / name).write_bytes(content)
    artifact_records = {
        name: {"bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}
        for name, content in artifact_bytes.items()
    }
    manifest = {
        "schema_version": 1,
        "model_run_id": run_id,
        "status": "complete",
        "training_ready": True,
        "trainer_invoked": True,
        "provider_requests_performed": False,
        "training_key": identity["training_key"],
        "evaluation_generation_id": identity["generation_id"],
        "policy_sha256": identity["policy_sha256"],
        "label_manifest_sha256": identity["label_manifest_sha256"],
        "holdout_cohort_sha256": cohort_sha,
        "selection_lock_sha256": artifact_records[
            "selection_locked_before_test.json"]["sha256"],
        "artifacts": artifact_records,
    }
    path = run_dir / "manifest.json"
    path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return path


def test_reserve_complete_read_only_exact_lookup_and_same_manifest_retry(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("complete")
    rows = [_row("vintage-test", "2026-02-01T00:00:00Z")]
    lineage = _lineage("vintage-test")
    reserved = _reserve(path, identity, rows, lineage)
    model_root = tmp_path / "models"
    model_root.mkdir()
    manifest_path = _write_final_manifest(model_root, identity, reserved["cohort_sha256"])

    completed = registry.complete_reservation(
        path,
        generation_id=identity["generation_id"],
        training_key=identity["training_key"],
        manifest_path=manifest_path,
        model_root=model_root,
    )
    before_lookup_mtime = path.stat().st_mtime_ns
    found = registry.lookup_completed(
        path,
        generation_id=identity["generation_id"],
        training_key=identity["training_key"],
        policy_sha256=identity["policy_sha256"],
        label_manifest_sha256=identity["label_manifest_sha256"],
        test_rows=rows,
        source_lineage=lineage,
        model_root=model_root,
    )
    assert completed["status"] == "complete"
    assert found is not None and found["status"] == "already_completed"
    assert path.stat().st_mtime_ns == before_lookup_mtime
    model_path = manifest_path.parent / "model.joblib"
    original_model = model_path.read_bytes()
    model_path.write_bytes(b"tampered model")
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.lookup_completed(
            path,
            generation_id=identity["generation_id"],
            training_key=identity["training_key"],
            policy_sha256=identity["policy_sha256"],
            label_manifest_sha256=identity["label_manifest_sha256"],
            test_rows=rows,
            source_lineage=lineage,
            model_root=model_root,
        )
    assert error.value.code == "run_artifact_hash_mismatch"
    model_path.write_bytes(original_model)
    preflight = registry.check_test_cohort(
        path,
        **identity,
        test_rows=rows,
        current_input_rows=rows,
        source_lineage=lineage,
        model_root=model_root,
    )
    assert preflight["status"] == "already_completed"

    # Completion is idempotent only for this same, still-valid final manifest.
    again = registry.complete_reservation(
        path,
        generation_id=identity["generation_id"],
        training_key=identity["training_key"],
        manifest_path=manifest_path,
        model_root=model_root,
    )
    assert again == completed


def test_reserved_retry_and_wrong_cohort_lookup_fail_closed(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("reserved")
    rows = [_row("vintage-test", "2026-02-01T00:00:00Z")]
    lineage = _lineage("vintage-test")
    _reserve(path, identity, rows, lineage)
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.lookup_completed(
            path,
            generation_id=identity["generation_id"],
            training_key=identity["training_key"],
            policy_sha256=identity["policy_sha256"],
            label_manifest_sha256=identity["label_manifest_sha256"],
            test_rows=rows,
            source_lineage=lineage,
            model_root=tmp_path,
        )
    assert error.value.code == "reservation_not_completed_review_required"
    check = registry.check_test_cohort(
        path,
        **identity,
        test_rows=rows,
        current_input_rows=rows,
        source_lineage=lineage,
    )
    assert check["status"] == "review_required"
    assert check["blocker"] == "reservation_exists_review_required"


def test_preflight_reports_generation_and_lineage_conflicts(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("preflight-conflicts")
    old_rows = [_row("old-vintage", "2026-01-01T00:00:00Z")]
    old_lineage = _lineage("old-vintage")
    _reserve(path, identity, old_rows, old_lineage)

    changed_key = dict(identity, training_key=_hash("other-key"))
    same_generation = registry.check_test_cohort(
        path,
        **changed_key,
        test_rows=old_rows,
        current_input_rows=old_rows,
        source_lineage=old_lineage,
    )
    assert same_generation["status"] == "review_required"
    assert same_generation["blocker"] == "generation_id_key_conflict"

    renamed = _row("renamed-vintage", "2026-03-01T00:00:00Z")
    renamed_lineage = _lineage("renamed-vintage", tag="new")
    renamed_lineage["renamed-vintage"]["candidate_artifact_sha256"] = old_lineage[
        "old-vintage"
    ]["candidate_artifact_sha256"]
    alias = registry.check_test_cohort(
        path,
        **_identity("preflight-alias"),
        test_rows=[renamed],
        current_input_rows=[renamed],
        source_lineage=renamed_lineage,
    )
    assert alias["status"] == "review_required"
    assert alias["blocker"] == "heldout_source_or_hash_reuse"


def test_completed_lookup_rejects_wrong_cohort_and_manifest_tampering(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    identity = _identity("lookup")
    rows = [_row("vintage-test", "2026-02-01T00:00:00Z")]
    lineage = _lineage("vintage-test")
    reserved = _reserve(path, identity, rows, lineage)
    model_root = tmp_path / "models"
    model_root.mkdir()
    manifest_path = _write_final_manifest(model_root, identity, reserved["cohort_sha256"])
    registry.complete_reservation(
        path,
        generation_id=identity["generation_id"],
        training_key=identity["training_key"],
        manifest_path=manifest_path,
        model_root=model_root,
    )
    other_rows = [_row("vintage-test", "2026-02-02T00:00:00Z")]
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.lookup_completed(
            path,
            generation_id=identity["generation_id"],
            training_key=identity["training_key"],
            policy_sha256=identity["policy_sha256"],
            label_manifest_sha256=identity["label_manifest_sha256"],
            test_rows=other_rows,
            source_lineage=lineage,
            model_root=model_root,
        )
    assert error.value.code == "completed_lookup_identity_conflict"

    manifest_path.write_text(manifest_path.read_text(encoding="utf-8") + " ",
                             encoding="utf-8")
    with pytest.raises(registry.HoldoutRegistryError) as error:
        registry.lookup_completed(
            path,
            generation_id=identity["generation_id"],
            training_key=identity["training_key"],
            policy_sha256=identity["policy_sha256"],
            label_manifest_sha256=identity["label_manifest_sha256"],
            test_rows=rows,
            source_lineage=lineage,
            model_root=model_root,
        )
    assert error.value.code == "completion_manifest_hash_mismatch"


def test_concurrent_claims_for_same_cohort_allow_exactly_one(tmp_path):
    path = tmp_path / "registry.sqlite3"
    _init(path)
    barrier = Barrier(2)
    rows = [_row("shared-vintage", "2026-01-01T00:00:00Z")]

    def claim(index: int) -> str:
        identity = _identity(f"concurrent-{index}")
        barrier.wait(timeout=5)
        try:
            _reserve(path, identity, rows, _lineage("shared-vintage"))
            return "reserved"
        except registry.HoldoutRegistryError as error:
            return error.status

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, (1, 2)))
    assert results.count("reserved") == 1
    assert results.count("review_required") == 1
    assert registry.verify_registry(path)["status"] == "valid"
