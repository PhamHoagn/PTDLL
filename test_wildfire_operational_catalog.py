from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

import wildfire_operational_catalog as catalog


NOW = "2026-10-03T00:00:00Z"
PAST = "2026-10-01T00:00:00Z"


def _write_json(path: Path, payload: dict) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    path.write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def _source_manifest(
    root: Path, archive_id: str, *, status: str = "complete",
    overrides: dict | None = None,
) -> tuple[Path, str]:
    directory = root / "data" / "wildfire_refresh" / "operational_sources" / archive_id
    payload = {
        "schema_version": 2,
        "archive_id": archive_id,
        "status": status,
        "created_at_utc": PAST,
        "target_end_exclusive_utc": PAST,
    }
    if overrides:
        payload.update(overrides)
    digest = _write_json(directory / "manifest.json", payload)
    return directory, digest


def _capture_identity() -> dict:
    return {
        "issue_time_utc": "2026-10-01T00:00:00.000000Z",
        "run_time_utc": "2026-09-30T00:00:00.000000Z",
        "forecast_hours_requested": 72,
        "weather_model": "ecmwf_ifs",
        "gold_run_id": "gold_fixture",
        "weather_reference_sha256": "a" * 64,
        "gold_manifest_sha256": "b" * 64,
        "grid_path": "data/gold/grid.parquet",
        "grid_sha256": "c" * 64,
        "weather_parameter_fingerprint": "d" * 64,
        "firms_availability_endpoint_template": "https://firms.test/[MAP_KEY]/all",
    }


def _capture_manifest_fields(identity: dict, *, include_key: bool) -> dict:
    payload = {
        "issue_time_utc": identity["issue_time_utc"],
        "gold_reference": {
            "gold_run_id": identity["gold_run_id"],
            "weather_points_sha256": identity["weather_reference_sha256"],
            "gold_manifest_sha256": identity["gold_manifest_sha256"],
            "grid_path": identity["grid_path"],
            "grid_sha256": identity["grid_sha256"],
        },
        "weather": {
            "run_initialization_time_utc": identity["run_time_utc"],
            "forecast_hours_requested": identity["forecast_hours_requested"],
            "model": identity["weather_model"],
            "parameter_fingerprint": identity["weather_parameter_fingerprint"],
        },
        "firms_availability": {
            "endpoint_template": identity["firms_availability_endpoint_template"],
        },
    }
    if include_key:
        payload["capture_key_sha256"] = catalog.source_capture_identity_sha256(identity)
    return payload


def _snapshot_manifest(
    root: Path, run_id: str, archive_id: str, source_hash: str,
    *, target_end: str = PAST,
) -> Path:
    directory = root / "data" / "wildfire_refresh" / "operational_viirs_swaths" / run_id
    payload = {
        "schema_version": 1,
        "run_id": run_id,
        "status": "inventory_complete",
        "created_at_utc": PAST,
        "source_plan": {
            "archive_id": archive_id,
            "source_archive_manifest_sha256": source_hash,
            "target_end_exclusive_utc": target_end,
        },
    }
    _write_json(directory / "manifest.json", payload)
    return directory


def _create_sources(root: Path, count: int) -> list[str]:
    archive_ids = [f"vintage_20261001_{index:04d}" for index in range(count)]
    for archive_id in archive_ids:
        _source_manifest(root, archive_id)
    return archive_ids


def test_missing_database_stays_missing_for_reads_and_dry_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    database = tmp_path / "catalog.sqlite3"

    page = catalog.read_source_page(root=tmp_path, db_path=database)
    plan = catalog.plan_backfill(root=tmp_path, db_path=database)
    identity_status = catalog.read_capture_identity_index_status(
        root=tmp_path, db_path=database,
    )
    snapshots = catalog.read_viirs_snapshots(
        "vintage_missing", "a" * 64, root=tmp_path, db_path=database,
    )

    assert page["status"] == "catalog_missing"
    assert page["rows"] == []
    assert plan["status"] == "dry_run"
    assert plan["sources"]["scanned"] == 0
    assert identity_status == {"status": "catalog_missing"}
    assert snapshots["status"] == "catalog_missing"
    assert snapshots["rows"] == []
    assert not database.exists()

    assert catalog.main([
        "backfill", "--root", str(tmp_path), "--database", str(database),
    ]) == 0
    capsys.readouterr()
    assert not database.exists()


def test_identity_index_status_detects_legacy_schema_without_writing(tmp_path: Path) -> None:
    database = catalog.resolve_database_path(root=tmp_path)
    database.parent.mkdir(parents=True)
    with sqlite3.connect(database) as connection:
        connection.execute(
            "CREATE TABLE catalog_meta (meta_key TEXT PRIMARY KEY, meta_value TEXT NOT NULL)"
        )
        connection.execute(
            "INSERT INTO catalog_meta(meta_key,meta_value) VALUES ('schema_version','1')"
        )
        connection.execute("CREATE TABLE source_archives (archive_id TEXT PRIMARY KEY)")
        connection.execute("INSERT INTO source_archives(archive_id) VALUES ('legacy_source')")
    before = database.read_bytes()

    status = catalog.read_capture_identity_index_status(root=tmp_path)

    assert status == {
        "status": "migration_required", "source_count": 1, "indexed_count": None,
    }
    assert database.read_bytes() == before


def test_inspect_source_capture_identity_reports_incomplete_core_fields() -> None:
    review = catalog.inspect_source_capture_identity({
        "archive_id": "vintage_incomplete_identity", "status": "failed",
    })

    assert review["identity_state"] == "incomplete"
    assert "issue_time_utc" in review["missing_core_fields"]
    assert "gold_manifest_sha256" in review["missing_core_fields"]


def test_default_database_is_under_injected_workspace(tmp_path: Path) -> None:
    path = catalog.resolve_database_path(root=tmp_path)

    assert path == (
        tmp_path / "data" / "wildfire_refresh" / "operational_cycles"
        / "operational_catalog.sqlite3"
    )


def test_backfill_validates_ids_paths_and_manifest_identity(tmp_path: Path) -> None:
    source_root = tmp_path / "data" / "wildfire_refresh" / "operational_sources"
    bad_id_dir = source_root / "bad archive id"
    _write_json(bad_id_dir / "manifest.json", {
        "archive_id": "bad archive id", "status": "complete",
        "target_end_exclusive_utc": PAST,
    })
    mismatch_dir = source_root / "vintage_mismatch"
    _write_json(mismatch_dir / "manifest.json", {
        "archive_id": "some_other_archive", "status": "complete",
        "target_end_exclusive_utc": PAST,
    })

    plan = catalog.plan_backfill(root=tmp_path)

    assert plan["sources"]["scanned"] == 2
    assert plan["sources"]["valid"] == 0
    assert plan["sources"]["invalid"] == 2
    assert {item["reason"] for item in plan["sources"]["issues"]} == {
        "archive_id_invalid", "manifest_identity_mismatch",
    }
    with pytest.raises(catalog.CatalogError, match="archive_id_invalid"):
        catalog.register_source_archive("../escape", root=tmp_path)
    with pytest.raises(catalog.CatalogError, match="path_outside_workspace"):
        catalog.plan_backfill(root=tmp_path, source_root=tmp_path.parent / "outside")


def test_backfill_counts_are_idempotent_and_link_snapshots_to_source(tmp_path: Path) -> None:
    archive_id = "vintage_20261001_0001"
    _directory, source_hash = _source_manifest(tmp_path, archive_id)
    _snapshot_manifest(tmp_path, "viirs_run_0001", archive_id, source_hash)
    database = tmp_path / "catalog.sqlite3"

    dry_run = catalog.plan_backfill(root=tmp_path, db_path=database)
    first = catalog.execute_backfill(root=tmp_path, db_path=database)
    second = catalog.execute_backfill(root=tmp_path, db_path=database)

    assert dry_run["sources"]["valid"] == 1
    assert dry_run["snapshots"]["valid"] == 1
    assert database.exists()  # the explicit execute created it
    assert first["sources"]["inserted"] == 1
    assert first["snapshots"]["inserted"] == 1
    assert second["sources"]["unchanged"] == 1
    assert second["snapshots"]["unchanged"] == 1
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM source_archives").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM viirs_snapshots").fetchone()[0] == 1


def test_page_wraps_fairly_and_only_commits_cursor_explicitly(tmp_path: Path) -> None:
    archive_ids = _create_sources(tmp_path, 4)
    catalog.execute_backfill(root=tmp_path)

    first = catalog.read_source_page(root=tmp_path, page_size=3, now_utc=NOW)
    assert [row["archive_id"] for row in first["rows"]] == archive_ids[:3]
    assert first["cursor_after"] == 3
    assert first["epoch_max_sequence"] == 4
    assert catalog.read_worker_cursor(root=tmp_path) is None

    catalog.commit_worker_cursor(
        first["cursor_after"], epoch_max_sequence=first["epoch_after"], root=tmp_path
    )
    second = catalog.read_source_page(root=tmp_path, page_size=3, now_utc=NOW)
    second_again = catalog.read_source_page(root=tmp_path, page_size=3, now_utc=NOW)
    assert [row["archive_id"] for row in second["rows"]] == [archive_ids[3], *archive_ids[:2]]
    assert second["wrapped"] is True
    assert second["cursor_after"] == 2
    assert [row["sequence"] for row in second_again["rows"]] == [
        row["sequence"] for row in second["rows"]
    ]
    assert catalog.read_worker_cursor(root=tmp_path) == 3

    catalog.commit_worker_cursor(
        second["cursor_after"], epoch_max_sequence=second["epoch_after"], root=tmp_path
    )
    third = catalog.read_source_page(root=tmp_path, page_size=3, now_utc=NOW)
    assert [row["archive_id"] for row in third["rows"]] == [archive_ids[2], archive_ids[3], archive_ids[0]]
    assert third["wrapped"] is True


def test_retry_wait_and_review_state_control_due_page(tmp_path: Path) -> None:
    archive_id = _create_sources(tmp_path, 1)[0]
    catalog.execute_backfill(root=tmp_path)
    catalog.update_retry_state(
        "source", archive_id, retry_state="retry_wait", retry_count=2,
        next_retry_utc="2026-10-04T00:00:00Z", root=tmp_path,
    )

    before_retry = catalog.read_source_page(root=tmp_path, now_utc=NOW)
    after_retry = catalog.read_source_page(
        root=tmp_path, now_utc="2026-10-05T00:00:00Z"
    )
    assert before_retry["due_rows"] == []
    assert after_retry["due_rows"][0]["retry_count"] == 2

    catalog.update_retry_state(
        "source", archive_id, retry_state="retry_wait", retry_count=3,
        next_retry_utc="2026-10-04T00:00:00Z", review_state="required",
        review_reason="integrity needs review", root=tmp_path,
    )
    held = catalog.read_source_page(root=tmp_path, now_utc="2026-10-05T00:00:00Z")
    assert held["due_rows"] == []

    catalog.update_retry_state(
        "source", archive_id, retry_state="pending", review_state="resolved",
        root=tmp_path,
    )
    released = catalog.read_source_page(root=tmp_path, now_utc="2026-10-05T00:00:00Z")
    assert [row["archive_id"] for row in released["due_rows"]] == [archive_id]
    assert released["due_rows"][0]["review_state"] == "resolved"


def test_source_reservation_precedes_manifest_registration_and_keeps_sequence(tmp_path: Path) -> None:
    archive_id = "vintage_20261001_reserved"
    identity = _capture_identity()
    reservation = catalog.reserve_source_archive(
        archive_id, PAST, root=tmp_path, created_at_utc=PAST,
        capture_identity=identity,
    )
    active = catalog.read_running_source_reservations(root=tmp_path)
    directory, _digest = _source_manifest(
        tmp_path, archive_id, overrides=_capture_manifest_fields(identity, include_key=True),
    )
    registered = catalog.register_source_archive(archive_id, root=tmp_path)
    repeated = catalog.register_source_archive(archive_id, root=tmp_path)

    assert reservation["status"] == "reserved"
    assert active["status"] == "ready"
    assert active["count"] == 1
    assert active["rows"][0]["archive_id"] == archive_id
    assert active["truncated"] is False
    assert registered["status"] == "updated"
    assert repeated["status"] == "unchanged"
    assert registered["sequence"] == reservation["sequence"]
    assert directory.is_dir()


def test_only_one_source_archive_reservation_can_run_at_a_time(tmp_path: Path) -> None:
    identity = _capture_identity()
    first = catalog.reserve_source_archive(
        "vintage_serial_first", PAST, root=tmp_path, capture_identity=identity,
    )

    with pytest.raises(catalog.CatalogError, match="source_archive_reservation_in_progress"):
        catalog.reserve_source_archive(
            "vintage_serial_second", PAST, root=tmp_path, capture_identity=identity,
        )

    reservations = catalog.read_running_source_reservations(root=tmp_path)
    assert first["status"] == "reserved"
    assert reservations["count"] == 1
    assert [row["archive_id"] for row in reservations["rows"]] == ["vintage_serial_first"]


def test_source_capture_identity_is_rechecked_inside_reservation_transaction(tmp_path: Path) -> None:
    identity = _capture_identity()
    _source_manifest(
        tmp_path, "vintage_prior_capture",
        overrides={
            "target_end_exclusive_utc": "2026-10-02T00:00:00Z",
            **_capture_manifest_fields(identity, include_key=True),
        },
    )
    catalog.register_source_archive("vintage_prior_capture", root=tmp_path)

    with pytest.raises(catalog.CatalogError, match="source_archive_capture_already_exists"):
        catalog.reserve_source_archive(
            "vintage_duplicate_attempt", "2026-10-03T00:00:00Z",
            root=tmp_path, capture_identity=identity,
        )

    page = catalog.read_source_archives_by_target_end(
        "2026-10-03T00:00:00Z", root=tmp_path, capture_identity=identity,
    )
    assert page["status"] == "ready"
    assert page["count"] == 0
    assert page["matching_count"] == 1
    assert [row["archive_id"] for row in page["rows"]] == ["vintage_prior_capture"]
    assert page["rows"][0]["capture_identity"]["capture_key_sha256"] == (
        catalog.source_capture_identity_sha256(identity)
    )


def test_capture_identity_index_finds_same_capture_after_target_end_drift(
    tmp_path: Path,
) -> None:
    identity = _capture_identity()
    _source_manifest(
        tmp_path, "vintage_target_drift",
        overrides={
            "target_end_exclusive_utc": "2026-10-02T00:00:00Z",
            **_capture_manifest_fields(identity, include_key=True),
        },
    )
    catalog.register_source_archive("vintage_target_drift", root=tmp_path)
    database = catalog.resolve_database_path(root=tmp_path)
    with sqlite3.connect(database) as connection:
        connection.execute(
            "UPDATE source_archives SET target_end_utc=? WHERE archive_id=?",
            (PAST, "vintage_target_drift"),
        )

    preflight = catalog.read_source_archives_by_target_end(
        PAST, root=tmp_path, capture_identity=identity,
    )
    assert preflight["status"] == "stale"
    assert preflight["issues"][0]["reason"].endswith(
        "catalog_source_manifest_mismatch"
    )
    with pytest.raises(catalog.CatalogError, match="source_capture_identity_catalog_stale"):
        catalog.reserve_source_archive(
            "vintage_target_drift_duplicate", PAST, root=tmp_path,
            capture_identity=identity,
        )


def test_capture_identity_reservation_requires_candidate_identity(tmp_path: Path) -> None:
    with pytest.raises(catalog.CatalogError, match="source_capture_identity_required"):
        catalog.reserve_source_archive("vintage_without_identity", PAST, root=tmp_path)


def test_future_capture_identity_index_version_is_read_only_blocked(tmp_path: Path) -> None:
    database = catalog.initialize_catalog(root=tmp_path)
    with sqlite3.connect(database) as connection:
        connection.execute(
            "UPDATE catalog_meta SET meta_value='99' "
            "WHERE meta_key='capture_identity_index_version'"
        )

    status = catalog.read_source_archives_by_target_end(
        PAST, root=tmp_path, capture_identity=_capture_identity(),
    )
    assert status["status"] == "migration_required"
    with pytest.raises(
        catalog.CatalogError, match="capture_identity_index_version_unsupported",
    ):
        catalog.execute_backfill(root=tmp_path)


def test_legacy_capture_identity_index_backfill_is_explicit_and_preserves_work_state(
    tmp_path: Path,
) -> None:
    identity = _capture_identity()
    archive_id = "vintage_identity_index_migration"
    _source_manifest(
        tmp_path, archive_id,
        overrides=_capture_manifest_fields(identity, include_key=True),
    )
    catalog.register_source_archive(archive_id, root=tmp_path)
    catalog.update_retry_state(
        "source", archive_id, retry_state="retry_wait", retry_count=4,
        next_retry_utc="2026-10-04T00:00:00Z", review_state="required",
        review_reason="preserve while rebuilding index", root=tmp_path,
    )
    database = catalog.resolve_database_path(root=tmp_path)
    with sqlite3.connect(database) as connection:
        connection.execute("DROP TABLE source_capture_identity_index")
        connection.execute(
            "DELETE FROM catalog_meta WHERE meta_key IN "
            "('capture_identity_index_version',?)",
            (catalog.CAPTURE_IDENTITY_INDEX_STATE_KEY,),
        )

    before = catalog.read_source_archives_by_target_end(
        PAST, root=tmp_path, capture_identity=identity,
    )
    assert before["status"] == "migration_required"
    migrated = catalog.execute_backfill(root=tmp_path)
    after = catalog.read_source_archives_by_target_end(
        PAST, root=tmp_path, capture_identity=identity,
    )
    with sqlite3.connect(database) as connection:
        work_state = connection.execute(
            "SELECT retry_state,retry_count,next_retry_utc,review_state,review_reason "
            "FROM source_archives WHERE archive_id=?", (archive_id,),
        ).fetchone()

    assert migrated["capture_identity_index"] == {"ready": 1}
    assert after["status"] == "ready"
    assert [row["archive_id"] for row in after["rows"]] == [archive_id]
    assert work_state == (
        "retry_wait", 4, "2026-10-04T00:00:00.000000Z", "required",
        "preserve while rebuilding index",
    )


def test_manifest_rejects_mismatched_planned_and_actual_weather_fingerprints(
    tmp_path: Path,
) -> None:
    identity = _capture_identity()
    fields = _capture_manifest_fields(identity, include_key=True)
    fields["target_end_exclusive_utc"] = "2026-10-02T00:00:00Z"
    fields["weather"]["request_fingerprint"] = "e" * 64
    _source_manifest(tmp_path, "vintage_capture_fingerprint_mismatch", overrides=fields)

    with pytest.raises(
        catalog.CatalogError,
        match="source_capture_weather_parameter_fingerprint_mismatch",
    ):
        catalog.register_source_archive("vintage_capture_fingerprint_mismatch", root=tmp_path)


def test_source_capture_reservation_blocks_matching_legacy_identity(tmp_path: Path) -> None:
    identity = _capture_identity()
    legacy = _capture_manifest_fields(identity, include_key=False)
    legacy["target_end_exclusive_utc"] = "2026-10-02T00:00:00Z"
    _source_manifest(tmp_path, "vintage_legacy_capture", overrides=legacy)
    catalog.register_source_archive("vintage_legacy_capture", root=tmp_path)

    with pytest.raises(catalog.CatalogError, match="source_archive_capture_requires_explicit_refresh"):
        catalog.reserve_source_archive(
            "vintage_legacy_duplicate", "2026-10-02T00:00:00Z",
            root=tmp_path, capture_identity=identity,
        )


def test_source_capture_reservation_fails_closed_for_incomplete_legacy_identity(
    tmp_path: Path,
) -> None:
    identity = _capture_identity()
    _source_manifest(
        tmp_path, "vintage_legacy_incomplete",
        overrides={"target_end_exclusive_utc": "2026-10-02T00:00:00Z"},
    )
    catalog.register_source_archive("vintage_legacy_incomplete", root=tmp_path)

    with pytest.raises(catalog.CatalogError, match="source_capture_identity_index_blocked"):
        catalog.reserve_source_archive(
            "vintage_legacy_maybe_duplicate", "2026-10-02T00:00:00Z",
            root=tmp_path, capture_identity=identity,
        )


def test_same_running_archive_id_cannot_be_reserved_twice(tmp_path: Path) -> None:
    catalog.reserve_source_archive(
        "vintage_same_running", PAST, root=tmp_path,
        capture_identity=_capture_identity(),
    )

    with pytest.raises(catalog.CatalogError, match="source_archive_id_already_reserved"):
        catalog.reserve_source_archive(
            "vintage_same_running", PAST, root=tmp_path,
            capture_identity=_capture_identity(),
        )


def test_capture_identity_read_blocks_unindexed_archive_directories(tmp_path: Path) -> None:
    _source_manifest(tmp_path, "vintage_unindexed_archive")

    result = catalog.read_source_archives_by_target_end(PAST, root=tmp_path)

    assert result["status"] == "stale"
    assert result["unindexed_count"] == 1
    assert result["issues"][0]["reason"] == "source_archive_catalog_backfill_required"


def test_viirs_reservation_and_registration_preserve_snapshot_sequence(tmp_path: Path) -> None:
    archive_id = "vintage_20261001_viirs"
    _source_dir, source_hash = _source_manifest(tmp_path, archive_id)
    catalog.register_source_archive(archive_id, root=tmp_path)

    reservation = catalog.reserve_viirs_snapshot(
        "viirs_run_reserved", archive_id, source_hash, target_end_utc=PAST,
        root=tmp_path, created_at_utc=PAST,
    )
    _snapshot_manifest(tmp_path, "viirs_run_reserved", archive_id, source_hash)
    registered = catalog.register_viirs_snapshot("viirs_run_reserved", root=tmp_path)

    assert reservation["status"] == "reserved"
    assert registered["status"] == "updated"
    assert registered["sequence"] == reservation["sequence"]
    with sqlite3.connect(catalog.resolve_database_path(root=tmp_path)) as connection:
        row = connection.execute(
            "SELECT status,source_manifest_sha256,retry_state FROM viirs_snapshots "
            "WHERE run_id=?", ("viirs_run_reserved",),
        ).fetchone()
    assert row == ("inventory_complete", source_hash, "complete")


def test_fixed_epoch_revisits_older_source_that_becomes_due_during_new_arrivals(
    tmp_path: Path,
) -> None:
    archive_ids = [f"vintage_epoch_{index}" for index in range(1, 5)]
    _source_manifest(tmp_path, archive_ids[0], status="running")
    for archive_id in archive_ids[1:]:
        _source_manifest(tmp_path, archive_id)
    catalog.execute_backfill(root=tmp_path)

    first = catalog.read_source_page(root=tmp_path, page_size=2, now_utc=NOW)
    assert [row["archive_id"] for row in first["rows"]] == archive_ids[:2]
    assert [row["archive_id"] for row in first["due_rows"]] == [archive_ids[1]]
    catalog.commit_worker_cursor(
        first["cursor_after"], epoch_max_sequence=first["epoch_after"], root=tmp_path
    )

    # New rows arrive beyond the fixed sweep bound while the first source
    # completes behind the cursor.
    for archive_id in ("vintage_epoch_5", "vintage_epoch_6"):
        _source_manifest(tmp_path, archive_id)
        catalog.register_source_archive(archive_id, root=tmp_path)
    _source_manifest(tmp_path, archive_ids[0], status="complete")
    catalog.register_source_archive(archive_ids[0], root=tmp_path)

    second = catalog.read_source_page(root=tmp_path, page_size=2, now_utc=NOW)
    assert [row["archive_id"] for row in second["rows"]] == archive_ids[2:]
    catalog.commit_worker_cursor(
        second["cursor_after"], epoch_max_sequence=second["epoch_after"], root=tmp_path
    )
    for archive_id in ("vintage_epoch_7", "vintage_epoch_8"):
        _source_manifest(tmp_path, archive_id)
        catalog.register_source_archive(archive_id, root=tmp_path)
    next_sweep = catalog.read_source_page(root=tmp_path, page_size=2, now_utc=NOW)

    assert next_sweep["epoch_max_sequence"] == 8
    assert [row["archive_id"] for row in next_sweep["rows"]] == archive_ids[:2]
    assert archive_ids[0] in {row["archive_id"] for row in next_sweep["due_rows"]}


def test_snapshot_lookup_matches_source_hash_in_stable_order(tmp_path: Path) -> None:
    archive_id = "vintage_snapshot_lookup"
    _source_dir, source_hash = _source_manifest(tmp_path, archive_id)
    _snapshot_manifest(tmp_path, "viirs_lookup_1", archive_id, source_hash)
    _snapshot_manifest(tmp_path, "viirs_lookup_2", archive_id, source_hash)
    catalog.execute_backfill(root=tmp_path)

    matching = catalog.read_viirs_snapshots(archive_id, source_hash, root=tmp_path)
    wrong_hash = catalog.read_viirs_snapshots(archive_id, "b" * 64, root=tmp_path)

    assert [row["run_id"] for row in matching["rows"]] == [
        "viirs_lookup_1", "viirs_lookup_2",
    ]
    assert all(row["source_manifest_sha256"] == source_hash for row in matching["rows"])
    assert wrong_hash["rows"] == []


def test_backfill_rejects_snapshot_for_failed_parent_or_wrong_target(tmp_path: Path) -> None:
    failed_id = "vintage_snapshot_failed_parent"
    _failed_dir, failed_hash = _source_manifest(tmp_path, failed_id, status="failed")
    _snapshot_manifest(tmp_path, "viirs_failed_parent", failed_id, failed_hash)

    mismatch_id = "vintage_snapshot_wrong_target"
    _source_dir, source_hash = _source_manifest(tmp_path, mismatch_id)
    _snapshot_manifest(
        tmp_path, "viirs_wrong_target", mismatch_id, source_hash,
        target_end="2026-10-02T00:00:00Z",
    )

    plan = catalog.plan_backfill(root=tmp_path)

    assert plan["snapshots"]["valid"] == 0
    assert plan["snapshots"]["invalid"] == 2
    assert {item["reason"] for item in plan["snapshots"]["issues"]} == {
        "snapshot_source_not_complete", "snapshot_source_target_end_mismatch",
    }


def test_register_snapshot_rejects_wrong_source_target(tmp_path: Path) -> None:
    archive_id = "vintage_register_wrong_target"
    _source_dir, source_hash = _source_manifest(tmp_path, archive_id)
    _snapshot_manifest(
        tmp_path, "viirs_register_wrong_target", archive_id, source_hash,
        target_end="2026-10-02T00:00:00Z",
    )

    with pytest.raises(catalog.CatalogError, match="snapshot_source_target_end_mismatch"):
        catalog.register_viirs_snapshot("viirs_register_wrong_target", root=tmp_path)


def test_execute_backfill_rechecks_manifest_before_catalog_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive_id = "vintage_manifest_changes_during_backfill"
    source_dir, _old_hash = _source_manifest(tmp_path, archive_id)
    original_scan = catalog._scan_root
    changed = False

    def scan_and_mutate(*args, **kwargs):
        nonlocal changed
        result = original_scan(*args, **kwargs)
        if not kwargs.get("snapshot") and not changed:
            _write_json(source_dir / "manifest.json", {
                "schema_version": 2,
                "archive_id": archive_id,
                "status": "failed",
                "created_at_utc": PAST,
                "target_end_exclusive_utc": PAST,
            })
            changed = True
        return result

    monkeypatch.setattr(catalog, "_scan_root", scan_and_mutate)
    database = tmp_path / "catalog.sqlite3"

    with pytest.raises(catalog.CatalogError, match="source_manifest_changed_during_backfill"):
        catalog.execute_backfill(root=tmp_path, db_path=database)

    assert database.exists()
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM source_archives").fetchone()[0] == 0
