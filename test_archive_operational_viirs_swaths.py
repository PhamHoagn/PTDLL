from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

import archive_operational_outcomes as outcome_archive
import archive_operational_viirs_swaths as viirs_archive


def _setup_source(monkeypatch: pytest.MonkeyPatch, root: Path) -> tuple[str, str, dict]:
    archive_id = "vintage_viirs_catalog_fixture"
    source_root = root / "data" / "wildfire_refresh" / "operational_sources"
    source_dir = source_root / archive_id
    source_dir.mkdir(parents=True)
    payload = {
        "schema_version": 2,
        "archive_id": archive_id,
        "status": "complete",
        "created_at_utc": "2026-09-30T00:00:00Z",
        "target_end_exclusive_utc": "2026-10-02T00:00:00Z",
    }
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    (source_dir / "manifest.json").write_bytes(body)
    source_hash = hashlib.sha256(body).hexdigest()
    plan = {
        "archive_id": archive_id,
        "status": "ready",
        "blockers": [],
        "executable_source_archive": True,
        "source_archive_manifest_sha256": source_hash,
        "target_start_utc": "2026-10-01T00:00:00Z",
        "target_end_exclusive_utc": "2026-10-02T00:00:00Z",
        "cmr_bbox_west_south_east_north": "105,10,110,15",
    }
    monkeypatch.setattr(outcome_archive, "ARCHIVE_ROOT", source_root)
    monkeypatch.setattr(viirs_archive, "ROOT", root)
    monkeypatch.setattr(
        viirs_archive, "ARCHIVE_ROOT",
        root / "data" / "wildfire_refresh" / "operational_viirs_swaths",
    )
    monkeypatch.setattr(
        viirs_archive, "CATALOG_DB_PATH",
        root / "data" / "wildfire_refresh" / "operational_cycles"
        / "operational_catalog.sqlite3",
    )
    monkeypatch.setattr(viirs_archive, "create_plan", lambda _archive_id: plan)
    return archive_id, source_hash, plan


def test_execute_registers_failed_attempt_before_rethrowing_provider_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive_id, source_hash, _plan = _setup_source(monkeypatch, tmp_path)

    def fail_search(*_args):
        raise RuntimeError("mock_cmr_failure")

    monkeypatch.setattr(viirs_archive, "_search_product", fail_search)

    with pytest.raises(viirs_archive.ViirsArchiveError) as caught:
        viirs_archive.execute(archive_id)

    assert caught.value.network_may_have_occurred is True
    assert caught.value.writes_may_have_occurred is True
    snapshots = viirs_archive.operational_catalog.read_viirs_snapshots(
        archive_id, source_hash, root=tmp_path,
        db_path=viirs_archive.CATALOG_DB_PATH,
    )
    assert len(snapshots["rows"]) == 1
    assert snapshots["rows"][0]["status"] == "failed"
    assert snapshots["rows"][0]["review_state"] == "required"
    run_id = snapshots["rows"][0]["run_id"]
    manifest = json.loads(
        (viirs_archive.ARCHIVE_ROOT / run_id / "manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["status"] == "failed"
    assert manifest["network_requests_performed"] is True
    assert manifest["inventory_complete"] is False


def test_execute_registers_complete_inventory_without_raw_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive_id, source_hash, _plan = _setup_source(monkeypatch, tmp_path)
    monkeypatch.setattr(
        viirs_archive, "_search_product",
        lambda product, *_args: ([], {"short_name": product["short_name"], "count": 0}),
    )

    result = viirs_archive.execute(archive_id)

    assert result["status"] == "inventory_complete"
    assert result["catalog_status"] == "updated"
    assert result["download_status"] == "not_requested"
    assert result["inventory_complete"] is True
    snapshots = viirs_archive.operational_catalog.read_viirs_snapshots(
        archive_id, source_hash, root=tmp_path,
        db_path=viirs_archive.CATALOG_DB_PATH,
    )
    assert [row["run_id"] for row in snapshots["rows"]] == [result["run_id"]]
    assert snapshots["rows"][0]["status"] == "inventory_complete"
