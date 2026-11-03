"""Run one scheduled capture cycle for prospective wildfire data.

The worker archives eligible outcomes from older captures, then captures one
new weather vintage and builds its unlabeled candidate. It never assigns
labels. ``--auto-train`` can invoke the trainer only after a complete settled
label bundle passes every read-only readiness gate; it also requires
``--execute``. By default the worker only prints a plan.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import archive_operational_vintages as vintage_collector
import archive_operational_viirs_swaths as viirs_archiver
import wildfire_operational_catalog as operational_catalog
import wildfire_operational_pipeline as pipeline


ROOT = Path(__file__).resolve().parent
CYCLE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_cycles"
UTC = timezone.utc
MODEL_CYCLE_HOURS = 6
MAX_VIIRS_SOURCE_SCAN = 1_000
MAX_VIIRS_ARCHIVES_PER_CYCLE = 5
MAX_SOURCE_MANIFEST_BYTES = 1024 * 1024
MAX_VIIRS_MANIFEST_BYTES = operational_catalog.MAX_VIIRS_MANIFEST_BYTES


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def _scheduled_times(args: argparse.Namespace, now_utc: datetime) -> tuple[str, str]:
    if bool(args.issue_time_utc) != bool(args.run_time_utc):
        raise ValueError("issue_time_and_run_time_must_be_provided_together")
    if args.issue_time_utc:
        issue_time = vintage_collector.parse_utc(args.issue_time_utc, "issue_time_utc")
        run_time = vintage_collector.parse_utc(args.run_time_utc, "run_time_utc")
    else:
        if args.issue_lead_minutes < 15:
            raise ValueError("issue_lead_minutes_must_be_at_least_15")
        if args.model_run_delay_hours < 0:
            raise ValueError("model_run_delay_hours_must_be_nonnegative")
        issue_candidate = now_utc + timedelta(minutes=args.issue_lead_minutes)
        issue_time = issue_candidate.replace(minute=0, second=0, microsecond=0)
        if issue_time < issue_candidate:
            issue_time += timedelta(hours=1)
        delayed_now = now_utc - timedelta(hours=args.model_run_delay_hours)
        cycle_hour = delayed_now.hour - delayed_now.hour % MODEL_CYCLE_HOURS
        run_time = delayed_now.replace(hour=cycle_hour, minute=0, second=0, microsecond=0)

    vintage_collector.validate_times(issue_time, run_time, args.forecast_hours)
    return issue_time.isoformat(), run_time.isoformat()


@contextmanager
def _cycle_lock() -> Iterator[None]:
    CYCLE_ROOT.mkdir(parents=True, exist_ok=True)
    lock_path = CYCLE_ROOT / ".cycle.lock"
    stream = lock_path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            if os.fstat(stream.fileno()).st_size == 0:
                stream.write(b"\0")
                stream.flush()
            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as error:
                raise RuntimeError("operational_cycle_already_running") from error
        else:
            import fcntl

            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                raise RuntimeError("operational_cycle_already_running") from error
        yield
    finally:
        try:
            if os.name == "nt":
                import msvcrt

                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        stream.close()


def _due_archives(now_utc: datetime) -> list[tuple[str, dict[str, Any]]]:
    due: list[tuple[str, dict[str, Any]]] = []
    archive_root = vintage_collector.ARCHIVE_ROOT
    if not archive_root.is_dir():
        return due
    for archive_path in sorted(archive_root.iterdir(), key=lambda item: item.name):
        if not archive_path.is_dir():
            continue
        archive_id = archive_path.name
        try:
            cycle = pipeline.inspect_cycle(archive_id)
            if cycle.get("status") != "awaiting_outcome_archive":
                continue
            manifest_path = archive_path / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            target_end = _parse_timestamp(manifest.get("target_end_exclusive_utc"))
            if target_end is not None and target_end <= now_utc:
                due.append((archive_id, cycle))
        except (OSError, ValueError, json.JSONDecodeError):
            # A malformed or unverified archive is never submitted for outcomes.
            continue
    return due


def _read_confined_archive_manifest(
    archive_root: Path, archive_id: str, identity_key: str, max_bytes: int,
) -> tuple[dict[str, Any], str]:
    """Read one bounded manifest after validating every path component."""
    safe_id = viirs_archiver.outcome_archive._safe_id(archive_id, identity_key)
    if archive_root.is_symlink():
        raise ValueError("archive_root_symlink_rejected")
    resolved_root = archive_root.resolve()
    project_root = ROOT.resolve()
    if (resolved_root == project_root or not resolved_root.is_relative_to(project_root)
            or not resolved_root.is_dir()):
        raise ValueError("archive_root_invalid")
    archive_path = archive_root / safe_id
    if archive_path.is_symlink():
        raise ValueError("archive_directory_symlink_rejected")
    resolved_archive = archive_path.resolve(strict=True)
    if (resolved_archive == resolved_root
            or not resolved_archive.is_relative_to(resolved_root)
            or not resolved_archive.is_dir()):
        raise ValueError("archive_directory_path_invalid")
    manifest_candidate = resolved_archive / "manifest.json"
    if manifest_candidate.is_symlink():
        raise ValueError("manifest_symlink_rejected")
    manifest_path = manifest_candidate.resolve(strict=True)
    if not manifest_path.is_relative_to(resolved_archive) or not manifest_path.is_file():
        raise ValueError("manifest_path_invalid")
    if manifest_path.stat().st_size > max_bytes:
        raise ValueError("manifest_too_large")
    body = manifest_path.read_bytes()
    if len(body) > max_bytes:
        raise ValueError("manifest_too_large")
    manifest = json.loads(body.decode("utf-8"))
    if not isinstance(manifest, dict):
        raise ValueError("manifest_invalid_shape")
    if manifest.get(identity_key) != safe_id:
        raise ValueError("manifest_identity_mismatch")
    return manifest, hashlib.sha256(body).hexdigest()


def _manifest_target_matches(manifest_value: Any, catalog_value: Any) -> bool:
    manifest_time = _parse_timestamp(manifest_value)
    catalog_time = _parse_timestamp(catalog_value)
    return manifest_time == catalog_time


def _due_viirs_archives(
    now_utc: datetime,
) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any]]:
    """Read a bounded catalog page and verify its source manifests before use."""
    raw_archive_root = Path(vintage_collector.ARCHIVE_ROOT)
    if raw_archive_root.is_symlink():
        return [], {"status": "catalog_stale", "source_directories_scanned": 0,
                    "blockers": ["viirs_source_archive_root_invalid"]}
    try:
        archive_root = raw_archive_root.resolve()
        if (archive_root == ROOT.resolve() or not archive_root.is_relative_to(ROOT.resolve())
                or not archive_root.is_dir()):
            raise ValueError("operational_source_archive_root_invalid")
        page = operational_catalog.read_source_page(
            root=ROOT, page_size=MAX_VIIRS_SOURCE_SCAN, now_utc=now_utc
        )
    except Exception as error:
        return [], {
            "status": "catalog_unavailable", "source_directories_scanned": 0,
            "blockers": ["viirs_catalog_unavailable"],
            "error": f"{type(error).__name__}:{str(error)[:120]}",
        }
    if page.get("status") == "catalog_missing":
        return [], {
            "status": "catalog_missing", "source_directories_scanned": 0,
            "blockers": ["viirs_catalog_missing"],
        }
    if page.get("status") != "ready":
        return [], {
            "status": "catalog_unavailable", "source_directories_scanned": 0,
            "blockers": ["viirs_catalog_unavailable"],
        }

    page_rows = page.get("rows")
    due_rows = page.get("due_rows")
    if not isinstance(page_rows, list) or not isinstance(due_rows, list):
        return [], {
            "status": "catalog_stale", "source_directories_scanned": 0,
            "blockers": ["viirs_catalog_stale_source"],
        }
    valid_rows: dict[str, dict[str, Any]] = {}
    stale: list[dict[str, str]] = []
    for row in page_rows:
        if not isinstance(row, dict):
            stale.append({"archive_id": "", "reason": "catalog_source_row_invalid"})
            continue
        archive_id = row.get("archive_id")
        try:
            manifest, digest = _read_confined_archive_manifest(
                archive_root, archive_id, "archive_id", MAX_SOURCE_MANIFEST_BYTES
            )
            manifest_target = manifest.get("target_end_exclusive_utc")
            if (row.get("manifest_sha256") != digest
                    or row.get("status") != manifest.get("status")
                    or not _manifest_target_matches(manifest_target, row.get("target_end_utc"))):
                raise ValueError("catalog_source_manifest_mismatch")
            valid_rows[archive_id] = manifest
        except Exception as error:
            stale.append({
                "archive_id": str(archive_id)[:120],
                "reason": f"{type(error).__name__}:{str(error)[:120]}",
            })
    if stale:
        return [], {
            "status": "catalog_stale", "source_directories_scanned": len(page_rows),
            "stale_sources": stale[:20], "blockers": ["viirs_catalog_stale_source"],
        }

    due_with_sequence: list[tuple[int, str, dict[str, Any]]] = []
    stale_due: list[dict[str, str]] = []
    for row in due_rows:
        if not isinstance(row, dict) or row.get("archive_id") not in valid_rows:
            stale_due.append({"archive_id": "", "reason": "catalog_due_source_not_in_page"})
            continue
        archive_id = row["archive_id"]
        try:
            target_end = _parse_timestamp(valid_rows[archive_id].get("target_end_exclusive_utc"))
            if (valid_rows[archive_id].get("status") != "complete"
                    or target_end is None or target_end > now_utc):
                raise ValueError("catalog_due_source_not_due")
            sequence = row.get("sequence")
            if isinstance(sequence, bool) or not isinstance(sequence, int):
                raise ValueError("catalog_source_sequence_invalid")
            due_with_sequence.append((sequence, archive_id, row))
        except Exception as error:
            stale_due.append({
                "archive_id": archive_id,
                "reason": f"{type(error).__name__}:{str(error)[:120]}",
            })
    if stale_due:
        return [], {
            "status": "catalog_stale", "source_directories_scanned": len(page_rows),
            "stale_sources": stale_due[:20], "blockers": ["viirs_catalog_stale_source"],
        }

    selected = due_with_sequence[:MAX_VIIRS_ARCHIVES_PER_CYCLE]
    due: list[tuple[str, dict[str, Any]]] = []
    for _sequence, archive_id, row in selected:
        try:
            target_end = _parse_timestamp(valid_rows[archive_id].get("target_end_exclusive_utc"))
            plan = viirs_archiver.create_plan(archive_id)
            if plan.get("source_archive_manifest_sha256") != row.get("manifest_sha256"):
                raise ValueError("catalog_source_plan_manifest_mismatch")
            if _parse_timestamp(plan.get("target_end_exclusive_utc")) != target_end:
                raise ValueError("catalog_source_plan_target_mismatch")
            due.append((archive_id, plan))
        except Exception as error:
            stale_due.append({
                "archive_id": archive_id,
                "reason": f"{type(error).__name__}:{str(error)[:120]}",
            })
    if stale_due:
        return [], {
            "status": "catalog_stale", "source_directories_scanned": len(page_rows),
            "stale_sources": stale_due[:20], "blockers": ["viirs_catalog_stale_source"],
        }
    cursor_after = page.get("cursor_after")
    if len(due_with_sequence) > MAX_VIIRS_ARCHIVES_PER_CYCLE:
        # Stop at the last source this cycle will actually process. The rest of
        # the due rows remain ahead of the cursor for the following cycle.
        cursor_after = selected[-1][0]
    return due, {
        "status": "ready",
        "source_directories_scanned": len(page_rows),
        "catalog_rows_scanned": len(page_rows),
        "page_size": MAX_VIIRS_SOURCE_SCAN,
        "page_wrapped": page.get("wrapped") is True,
        "cursor_before": page.get("cursor_before"),
        "cursor_after": cursor_after,
        "epoch_max_sequence": page.get("epoch_max_sequence"),
        "epoch_after": page.get("epoch_after"),
        "eligible_count": len(due_with_sequence),
        "per_cycle_limit": MAX_VIIRS_ARCHIVES_PER_CYCLE,
        "deferred_count": max(0, len(due_with_sequence) - MAX_VIIRS_ARCHIVES_PER_CYCLE),
        "blockers": [],
    }


def _existing_viirs_snapshot(
    archive_id: str, source_manifest_sha256: str, *, download_requested: bool,
) -> dict[str, Any] | None:
    try:
        indexed = operational_catalog.read_viirs_snapshots(
            archive_id, source_manifest_sha256, root=ROOT
        )
    except Exception as error:
        return {
            "status": "viirs_catalog_unavailable", "archive_id": archive_id,
            "error": f"{type(error).__name__}:{str(error)[:120]}",
            "writes_or_network_requests_performed": False,
        }
    if indexed.get("status") == "catalog_missing":
        return {
            "status": "viirs_catalog_missing", "archive_id": archive_id,
            "writes_or_network_requests_performed": False,
        }
    if indexed.get("status") != "ready":
        return {
            "status": "viirs_catalog_unavailable", "archive_id": archive_id,
            "writes_or_network_requests_performed": False,
        }
    rows = indexed.get("rows")
    if not isinstance(rows, list):
        return {
            "status": "viirs_catalog_stale_snapshot", "archive_id": archive_id,
            "writes_or_network_requests_performed": False,
        }
    raw_archive_root = Path(viirs_archiver.ARCHIVE_ROOT)
    try:
        archive_root = viirs_archiver._confined_archive_root()
    except (OSError, ValueError) as error:
        return {
            "status": "viirs_archive_root_invalid", "archive_id": archive_id,
            "error": f"{type(error).__name__}:{str(error)[:120]}",
            "writes_or_network_requests_performed": False,
        }
    if raw_archive_root.is_symlink():
        return {
            "status": "viirs_catalog_stale_snapshot", "archive_id": archive_id,
            "writes_or_network_requests_performed": False,
        }
    if not rows:
        return None
    if not archive_root.is_dir():
        return {
            "status": "viirs_catalog_stale_snapshot", "archive_id": archive_id,
            "writes_or_network_requests_performed": False,
        }

    ready_inventory: dict[str, Any] | None = None
    reusable_archive: dict[str, Any] | None = None
    review_required: dict[str, Any] | None = None
    for row in rows:
        if not isinstance(row, dict):
            return {
                "status": "viirs_catalog_stale_snapshot", "archive_id": archive_id,
                "writes_or_network_requests_performed": False,
            }
        snapshot_run_id = row.get("run_id")
        try:
            manifest, digest = _read_confined_archive_manifest(
                archive_root, snapshot_run_id, "run_id", MAX_VIIRS_MANIFEST_BYTES
            )
            source_plan = manifest.get("source_plan")
            if not isinstance(source_plan, dict):
                raise ValueError("snapshot_source_plan_invalid")
            if (row.get("manifest_sha256") != digest
                    or row.get("status") != manifest.get("status")
                    or source_plan.get("archive_id") != archive_id
                    or source_plan.get("source_archive_manifest_sha256") != source_manifest_sha256
                    or row.get("archive_id") != archive_id
                    or row.get("source_manifest_sha256") != source_manifest_sha256
                    or not _manifest_target_matches(
                        source_plan.get("target_end_exclusive_utc"),
                        row.get("target_end_utc"),
                    )):
                raise ValueError("catalog_snapshot_manifest_mismatch")
            status = manifest.get("status")
        except Exception as error:
            return {
                "status": "viirs_catalog_stale_snapshot", "archive_id": archive_id,
                "run_id": snapshot_run_id,
                "error": f"{type(error).__name__}:{str(error)[:120]}",
                "writes_or_network_requests_performed": False,
            }
        try:
            snapshot_validation = viirs_archiver.validate_existing_snapshot(
                snapshot_run_id, source_manifest_sha256
            )
        except Exception as error:
            review_required = review_required or {
                "status": "previous_viirs_snapshot_review_required",
                "archive_id": archive_id,
                "run_id": snapshot_run_id,
                "validation_error": f"{type(error).__name__}:{str(error)[:120]}",
                "writes_or_network_requests_performed": False,
            }
            continue
        if status == "partial":
            review_required = review_required or {
                "status": "previous_viirs_snapshot_partial_review_required",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "writes_or_network_requests_performed": False,
            }
            continue
        if (download_requested and status == "inventory_complete"
                and manifest.get("download_requested") is False
                and manifest.get("download_status") == "not_requested"
                and manifest.get("inventory_complete") is True):
            ready_inventory = ready_inventory or {
                "status": "existing_viirs_inventory_ready_for_download",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "inventory_count": manifest.get("inventory_count"),
                "writes_or_network_requests_performed": False,
            }
        if (manifest.get("inventory_complete") is True
                and status == "complete"
                and snapshot_validation.get("raw_artifacts_verified") is True
                and manifest.get("download_requested") is True
                and manifest.get("download_status") == "complete"):
            reusable_archive = reusable_archive or {
                "status": "existing_viirs_archive_reused",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "inventory_count": manifest.get("inventory_count"),
                "download_status": manifest.get("download_status"),
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        elif (manifest.get("inventory_complete") is True
                and status == "inventory_complete"
                and snapshot_validation.get("status") == "inventory_complete"
                and manifest.get("download_requested") is False
                and manifest.get("download_status") == "not_requested"
                and not download_requested):
            reusable_archive = reusable_archive or {
                "status": "existing_viirs_archive_reused",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "inventory_count": manifest.get("inventory_count"),
                "download_status": manifest.get("download_status"),
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        elif status in {"inventory_complete", "complete"}:
            review_required = review_required or {
                "status": "previous_viirs_snapshot_review_required",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "writes_or_network_requests_performed": False,
            }
        elif status not in {"inventory_complete", "complete", "partial"}:
            review_required = review_required or {
                "status": "previous_viirs_snapshot_review_required",
                "run_id": snapshot_run_id, "archive_id": archive_id,
                "writes_or_network_requests_performed": False,
            }
    return reusable_archive or review_required or ready_inventory


def _register_created_viirs_snapshot(result: dict[str, Any], archive_id: str) -> dict[str, Any]:
    """Index a newly written snapshot so later cycles can find it without scans."""
    run_id = result.get("run_id")
    if not isinstance(run_id, str):
        return result
    try:
        registration = operational_catalog.register_viirs_snapshot(
            run_id, root=ROOT, source_root=vintage_collector.ARCHIVE_ROOT,
            viirs_root=viirs_archiver.ARCHIVE_ROOT,
        )
        return {**result, "catalog_registration_status": registration.get("status")}
    except Exception as error:
        return {
            **result,
            "status": "viirs_catalog_registration_failed",
            "archive_id": archive_id,
            "catalog_registration_status": "failed",
            "error": f"{type(error).__name__}:{str(error)[:120]}",
            "network_requests_performed": result.get("network_requests_performed") is True,
            "files_written": result.get("files_written") is True,
            "writes_or_network_requests_performed": True,
        }


def _viirs_stage(args: argparse.Namespace, *, now_utc: datetime,
                 activity: dict[str, bool] | None = None) -> dict[str, Any]:
    download_requested = getattr(args, "download_viirs", False) is True
    max_total_bytes = getattr(
        args, "viirs_max_total_bytes", viirs_archiver.DEFAULT_MAX_TOTAL_BYTES
    )
    due, scan = _due_viirs_archives(now_utc)
    records: list[dict[str, Any]] = []

    def keep_record(item: dict[str, Any]) -> None:
        records.append(item)
        _record_cycle_side_effects(activity, item)

    for archive_id, plan in due:
        existing = _existing_viirs_snapshot(
            archive_id, plan["source_archive_manifest_sha256"],
            download_requested=download_requested,
        )
        if existing is not None:
            if existing.get("status") == "existing_viirs_inventory_ready_for_download":
                if not args.execute:
                    existing["would_download_from_existing_inventory"] = True
                    keep_record(existing)
                    continue
                try:
                    result = viirs_archiver.download_existing_inventory(
                        existing["run_id"], max_total_bytes=max_total_bytes
                    )
                    result = _register_created_viirs_snapshot(result, archive_id)
                    keep_record({
                        "status": result.get("status"),
                        "archive_id": archive_id,
                        "run_id": result.get("run_id"),
                        "inventory_parent_run_id": existing["run_id"],
                        "inventory_count": result.get("inventory_count"),
                        "download_status": result.get("download_status"),
                        "downloaded_bytes": result.get("downloaded_bytes"),
                        "error_code": result.get("error_code"),
                        "catalog_registration_status": result.get("catalog_registration_status"),
                        "error": result.get("error"),
                        "network_requests_performed": result.get("network_requests_performed") is True,
                        "files_written": result.get("files_written") is True,
                        "training_ready": False,
                        "labels_assigned": False,
                        "writes_or_network_requests_performed": bool(
                            result.get("network_requests_performed") is True
                            or result.get("files_written") is True
                            or result.get("writes_or_network_requests_performed") is True
                        ),
                    })
                except Exception as error:
                    network_may = getattr(error, "network_may_have_occurred", False) is True
                    writes_may = getattr(error, "writes_may_have_occurred", False) is True
                    keep_record({
                        "status": "viirs_archive_failed",
                        "archive_id": archive_id,
                        "inventory_parent_run_id": existing["run_id"],
                        "error": f"{type(error).__name__}:{str(error)[:160]}",
                        "network_requests_may_have_occurred": network_may,
                        "files_may_have_been_written": writes_may,
                        "training_ready": False,
                        "labels_assigned": False,
                        "writes_or_network_requests_performed": network_may or writes_may,
                    })
                continue
            keep_record(existing)
            continue
        if not args.execute:
            keep_record({
                "status": "dry_run",
                "archive_id": archive_id,
                "target_end_exclusive_utc": plan["target_end_exclusive_utc"],
                "would_query_cmr": True,
                "would_download_raw_files": download_requested,
                "blockers": plan.get("blockers", []),
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            })
            continue
        try:
            result = viirs_archiver.execute(
                archive_id,
                download=download_requested,
                max_total_bytes=max_total_bytes,
            )
            result = _register_created_viirs_snapshot(result, archive_id)
            keep_record({
                "status": result.get("status"),
                "archive_id": archive_id,
                "run_id": result.get("run_id"),
                "manifest_path": result.get("manifest_path"),
                "inventory_count": result.get("inventory_count"),
                "inventory_known_size_bytes": result.get("inventory_known_size_bytes"),
                "download_status": result.get("download_status"),
                "downloaded_bytes": result.get("downloaded_bytes"),
                "error_code": result.get("error_code"),
                "catalog_registration_status": result.get("catalog_registration_status"),
                "error": result.get("error"),
                "network_requests_performed": result.get("network_requests_performed") is True,
                "files_written": result.get("files_written") is True,
                "training_ready": False,
                "labels_assigned": False,
                "writes_or_network_requests_performed": bool(
                    result.get("network_requests_performed") is True
                    or result.get("files_written") is True
                    or result.get("writes_or_network_requests_performed") is True
                ),
            })
        except Exception as error:
            network_may = getattr(error, "network_may_have_occurred", False) is True
            writes_may = getattr(error, "writes_may_have_occurred", False) is True
            keep_record({
                "status": "viirs_archive_failed",
                "archive_id": archive_id,
                "error": f"{type(error).__name__}:{str(error)[:160]}",
                "network_requests_may_have_occurred": network_may,
                "files_may_have_been_written": writes_may,
                "training_ready": False,
                "labels_assigned": False,
                "writes_or_network_requests_performed": network_may or writes_may,
            })
    failure_statuses = {
        "viirs_archive_failed", "partial", "previous_viirs_snapshot_partial_review_required",
        "previous_viirs_snapshot_review_required", "viirs_archive_root_invalid",
        "viirs_catalog_missing", "viirs_catalog_unavailable",
        "viirs_catalog_stale_snapshot", "viirs_catalog_registration_failed",
    }
    failed = any(item.get("status") in failure_statuses for item in records)
    blockers = list(scan.get("blockers", []))
    if scan.get("deferred_count", 0):
        blockers.append("viirs_due_archives_deferred_by_cycle_limit")
    cursor_ready = scan.get("status") == "ready"
    cursor_proposal = {
        "cursor_after": scan.get("cursor_after"),
        "epoch_after": scan.get("epoch_after"),
    } if cursor_ready else None
    if cursor_ready:
        cursor_commit_status = "pending" if args.execute else "not_committed_dry_run"
    else:
        cursor_commit_status = "not_available"
    return {
        "status": ("dry_run" if not args.execute else
                   "partial" if failed or blockers else "complete" if records else "not_due"),
        "due_count": len(due),
        "eligible_count": scan.get("eligible_count", len(due)),
        "deferred_count": scan.get("deferred_count", 0),
        "source_scan_limit_reached": (
            scan.get("catalog_rows_scanned", 0) >= MAX_VIIRS_SOURCE_SCAN
        ),
        "catalog_cursor_after": scan.get("cursor_after"),
        "catalog_epoch_after": scan.get("epoch_after"),
        "catalog_cursor_commit": {
            "status": cursor_commit_status,
            **(cursor_proposal or {}),
        },
        "records": records,
        "source_scan": scan,
        "blockers": blockers,
        "download_requested": download_requested,
        "labels_assigned": False,
        "training_ready": False,
        "trainer_invoked": False,
        "writes_or_network_requests_performed": any(
            item.get("writes_or_network_requests_performed") is True for item in records
        ),
    }


def _outcome_stage(archive_id: str, *, execute: bool) -> dict[str, Any]:
    args = argparse.Namespace(
        archive_id=archive_id,
        execute=execute,
        allow_additional_snapshot=False,
    )
    try:
        result = pipeline.capture_outcomes(args)
        if execute and result.get("status") == "complete":
            snapshot_id = result.get("snapshot_id")
            if not isinstance(snapshot_id, str):
                raise ValueError("completed_outcome_snapshot_id_missing")
            evidence = pipeline.observation_evidence.execute(archive_id, snapshot_id)
            return {"archive_id": archive_id, **result,
                    "observation_evidence": evidence,
                    "labels_assigned": False,
                    "training_ready": False,
                    "trainer_invoked": False,
                    "writes_or_network_requests_performed": bool(
                        result.get("writes_or_network_requests_performed") is True
                        or evidence.get("writes_performed") is True
                    )}
        return {"archive_id": archive_id, **result,
                "observation_evidence": {"status": "pending_until_outcome_complete"},
                "labels_assigned": False,
                "training_ready": False,
                "trainer_invoked": False}
    except Exception as error:
        is_evidence_error = "snapshot_id" in locals() and result.get("status") == "complete"
        if is_evidence_error:
            return {
                "archive_id": archive_id,
                "snapshot_id": snapshot_id,
                "status": "observation_evidence_failed",
                "outcome": result,
                "error": f"{type(error).__name__}:{str(error)[:160]}",
                "labels_assigned": False,
                "training_ready": False,
                "trainer_invoked": False,
                "writes_or_network_requests_performed": bool(
                    result.get("writes_or_network_requests_performed") is True
                    or getattr(error, "side_effects_may_have_occurred", False)
                ),
            }
        return {
            "archive_id": archive_id,
            "status": "outcome_stage_failed",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "trainer_invoked": False,
            "writes_or_network_requests_performed": bool(
                getattr(error, "side_effects_may_have_occurred", False)
            ),
        }


def _pending_evidence_jobs(
    *, excluded: set[tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """Find verified complete outcome snapshots whose evidence is absent or invalid."""
    excluded = excluded or set()
    jobs: list[dict[str, Any]] = []
    archive_root = vintage_collector.ARCHIVE_ROOT.resolve()
    if not archive_root.is_relative_to(ROOT.resolve()) or archive_root == ROOT.resolve():
        return jobs
    if not archive_root.is_dir():
        return jobs
    for archive_path in sorted(archive_root.iterdir(), key=lambda item: item.name):
        if not archive_path.is_dir():
            continue
        archive_id = archive_path.name
        try:
            cycle = pipeline.inspect_cycle(archive_id)
        except (OSError, ValueError):
            continue
        if (cycle.get("source_archive_integrity_verified") is not True
                or cycle.get("candidate_integrity_verified") is not True):
            continue
        for snapshot in cycle.get("outcome_snapshots", []):
            if not isinstance(snapshot, dict) or snapshot.get("integrity_verified") is not True:
                continue
            snapshot_id = snapshot.get("snapshot_id")
            if not isinstance(snapshot_id, str) or (archive_id, snapshot_id) in excluded:
                continue
            try:
                plan = pipeline.observation_evidence.create_plan(archive_id, snapshot_id)
            except Exception as error:
                jobs.append({
                    "archive_id": archive_id,
                    "snapshot_id": snapshot_id,
                    "status": "evidence_verification_failed",
                    "error": f"{type(error).__name__}:{str(error)[:160]}",
                })
                continue
            if plan.get("status") != "existing_evidence_verified":
                jobs.append({
                    "archive_id": archive_id,
                    "snapshot_id": snapshot_id,
                    "status": "pending_evidence",
                })
    return jobs


def _evidence_stage(job: dict[str, Any], *, execute: bool) -> dict[str, Any]:
    archive_id = job["archive_id"]
    snapshot_id = job["snapshot_id"]
    try:
        result = (pipeline.observation_evidence.execute(archive_id, snapshot_id)
                  if execute else
                  pipeline.observation_evidence.create_plan(archive_id, snapshot_id))
        return {
            "archive_id": archive_id,
            "snapshot_id": snapshot_id,
            **result,
            "labels_assigned": False,
            "training_ready": False,
            "trainer_invoked": False,
            "writes_or_network_requests_performed": result.get("writes_performed") is True,
        }
    except Exception as error:
        return {
            "archive_id": archive_id,
            "snapshot_id": snapshot_id,
            "status": "observation_evidence_failed",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "labels_assigned": False,
            "training_ready": False,
            "trainer_invoked": False,
            "writes_or_network_requests_performed": bool(
                getattr(error, "side_effects_may_have_occurred", False)
            ),
        }


def _find_existing_collection(
    gold_run_id: str,
    issue_time_utc: str,
    run_time_utc: str,
    forecast_hours: int,
    *,
    execute: bool,
) -> dict[str, Any] | None:
    archive_root = vintage_collector.ARCHIVE_ROOT
    if not archive_root.is_dir():
        return None
    issue_time = _parse_timestamp(issue_time_utc)
    run_time = _parse_timestamp(run_time_utc)
    for archive_path in sorted(archive_root.iterdir(), key=lambda item: item.name):
        if not archive_path.is_dir():
            continue
        try:
            manifest = json.loads((archive_path / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        weather = manifest.get("weather")
        gold = manifest.get("gold_reference")
        if not isinstance(weather, dict) or not isinstance(gold, dict):
            continue
        if (manifest.get("status") != "complete"
                or gold.get("gold_run_id") != gold_run_id
                or weather.get("forecast_hours_requested") != forecast_hours
                or _parse_timestamp(manifest.get("issue_time_utc")) != issue_time
                or _parse_timestamp(weather.get("run_initialization_time_utc")) != run_time):
            continue
        try:
            cycle = pipeline.inspect_cycle(archive_path.name)
        except (OSError, ValueError):
            continue
        if cycle.get("source_archive_integrity_verified") is not True:
            continue
        if cycle.get("candidate_integrity_verified") is True:
            return {
                "status": "existing_archive_reused",
                "archive_id": archive_path.name,
                "cycle_status": cycle.get("status"),
                "candidate_integrity_verified": True,
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        candidate_dir = pipeline.candidate_builder.CANDIDATE_ROOT / archive_path.name
        if candidate_dir.exists():
            return {
                "status": "existing_archive_candidate_invalid",
                "archive_id": archive_path.name,
                "candidate_integrity_verified": False,
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        if not execute:
            return {
                "status": "existing_archive_candidate_missing",
                "archive_id": archive_path.name,
                "candidate_integrity_verified": False,
                "would_rebuild_candidate_from_verified_archive": True,
                "training_ready": False,
                "writes_or_network_requests_performed": False,
            }
        try:
            pipeline.candidate_builder.write_candidate(archive_path.name)
            repaired_cycle = pipeline.inspect_cycle(archive_path.name)
        except Exception as error:
            return {
                "status": "existing_archive_candidate_rebuild_failed",
                "archive_id": archive_path.name,
                "error": f"{type(error).__name__}:{str(error)[:160]}",
                "training_ready": False,
                "writes_or_network_requests_performed": True,
            }
        if repaired_cycle.get("candidate_integrity_verified") is True:
            return {
                "status": "existing_archive_reused_candidate_rebuilt",
                "archive_id": archive_path.name,
                "candidate_integrity_verified": True,
                "training_ready": False,
                "writes_or_network_requests_performed": True,
            }
        return {
            "status": "existing_archive_candidate_rebuild_failed",
            "archive_id": archive_path.name,
            "candidate_integrity_verified": False,
            "training_ready": False,
            "writes_or_network_requests_performed": True,
        }
    return None


def _training_plan_summary(*, auto_train: bool = False) -> dict[str, Any]:
    """Run local preflight; optionally fit only from a fully ready label bundle."""
    try:
        import train_operational_wildfire_model as trainer

        plan = pipeline.create_training_plan()
        if not isinstance(plan, dict):
            raise TypeError("training_plan_result_not_an_object")
    except Exception as error:
        return {
            "status": "unavailable",
            "planner_training_ready": False,
            "trainer_invoked": False,
            "provider_requests_performed": False,
            "writes_performed": False,
            "counts": {},
            "blockers": [f"training_plan_unavailable:{type(error).__name__}"],
        }

    provider_requests = plan.get("provider_requests_performed") is True
    writes = plan.get("writes_performed") is True
    trainer_invoked = plan.get("trainer_invoked") is True
    contract_violation = provider_requests or writes or trainer_invoked
    plan_status = plan.get("status")
    status_valid = isinstance(plan_status, str) and plan_status in {
        "blocked", "ready", "already_trained", "review_required",
        "reconciliation_available",
    }
    plan_training_ready = plan.get("training_ready")
    reconciliation_required = plan.get("reconciliation_required")
    readiness_consistent = (
        isinstance(plan_training_ready, bool)
        and isinstance(reconciliation_required, bool)
        and plan_training_ready == (plan_status in {"ready", "already_trained"})
        and reconciliation_required == (plan_status == "reconciliation_available")
    ) if status_valid else False
    blockers = plan.get("blockers")
    contract_violation = contract_violation or (status_valid and not readiness_consistent)
    result = {
        "status": (
            "contract_violation" if contract_violation else
            plan_status if status_valid else "unavailable"
        ),
        "planner_training_ready": plan_training_ready is True,
        "reconciliation_required": reconciliation_required is True,
        "trainer_invoked": trainer_invoked,
        "provider_requests_performed": provider_requests,
        "writes_performed": writes,
        "label_bundle_path": plan.get("label_bundle_path"),
        "label_bundle_discovery": plan.get("label_bundle_discovery"),
        "prospective_training": plan.get("prospective_training"),
        "source_readiness": plan.get("source_readiness"),
        "blockers": (
            ["training_planner_reported_disallowed_side_effects"]
            if contract_violation
            else ["training_planner_status_readiness_mismatch"]
            if status_valid and not readiness_consistent
            else ["training_planner_status_unrecognized"] if not status_valid
            else blockers if isinstance(blockers, list) else []
        ),
    }

    execute_training_step = (
        result["status"] == "ready"
        and result["planner_training_ready"] is True
    ) or (
        result["status"] == "reconciliation_available"
        and result["reconciliation_required"] is True
    )
    if auto_train and execute_training_step:
        bundle_path = result.get("label_bundle_path")
        discovery = result.get("label_bundle_discovery")
        if (not isinstance(bundle_path, str)
                or not isinstance(discovery, dict)
                or discovery.get("status") != "found"
                or not isinstance(discovery.get("bundle_id"), str)):
            return {
                **result,
                "status": "review_required",
                "blockers": ["auto_train_bundle_discovery_identity_missing"],
            }
        try:
            bundle_dir = Path(bundle_path)
            label_root = trainer.LABEL_BUNDLE_ROOT.resolve(strict=True)
            resolved_bundle = bundle_dir.resolve(strict=True)
            resolved_discovery_path = Path(
                discovery.get("bundle_path", "")
            ).resolve(strict=True)
            if (bundle_dir.is_symlink()
                    or not resolved_bundle.is_dir()
                    or resolved_bundle.parent != label_root
                    or resolved_bundle.name != discovery["bundle_id"]
                    or resolved_discovery_path != resolved_bundle):
                raise ValueError("auto_train_bundle_path_identity_mismatch")
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            return {
                **result,
                "status": "review_required",
                "blockers": [
                    f"auto_train_bundle_path_invalid:{type(error).__name__}"
                ],
            }
        try:
            training = trainer.train(resolved_bundle)
        except Exception as error:
            writes_may_have_occurred = getattr(error, "writes_performed", None)
            return {
                **result,
                "status": "training_failed",
                "planner_training_ready": False,
                "trainer_invoked": getattr(error, "trainer_invoked", False) is True,
                "writes_performed": writes_may_have_occurred is not False,
                "provider_requests_performed": False,
                "blockers": [f"training_failed:{type(error).__name__}"],
            }
        training_status = getattr(training, "status", None)
        training_invoked = getattr(training, "trainer_invoked", None)
        training_writes = getattr(training, "writes_performed", None)
        result_shape_valid = (
            isinstance(training_status, str)
            and training_status in {
                "complete", "already_trained", "reservation_reconciled",
                "review_required",
            }
            and isinstance(training_invoked, bool)
            and isinstance(training_writes, bool)
            and (training_status != "complete" or (training_invoked and training_writes))
            and (training_status != "already_trained" or (
                not training_invoked and not training_writes
            ))
            and (training_status != "reservation_reconciled" or not training_invoked)
        )
        if not result_shape_valid:
            return {
                **result,
                "status": "contract_violation",
                "planner_training_ready": False,
                "trainer_invoked": training_invoked is True,
                "writes_performed": training_writes is not False,
                "blockers": ["trainer_result_status_unrecognized"],
            }
        if training_status == "review_required":
            return {
                **result,
                "status": "review_required",
                "planner_training_ready": False,
                "trainer_invoked": training_invoked,
                "writes_performed": training_writes,
                "training_key": getattr(training, "training_key", None),
                "model_run_dir": str(getattr(training, "path", "")),
                "blockers": ([getattr(training, "blocker")]
                             if getattr(training, "blocker", None)
                             else ["trainer_revalidation_requires_review"]),
            }
        return {
            **result,
            "status": training_status,
            "planner_training_ready": training_status in {
                "complete", "already_trained", "reservation_reconciled",
            },
            "reconciliation_required": False,
            "holdout_reservation_reconciled": (
                training_status == "reservation_reconciled"
            ),
            "trainer_invoked": training_invoked,
            "writes_performed": training_writes,
            "training_key": getattr(training, "training_key", None),
            "model_run_dir": str(getattr(training, "path", "")),
            "blockers": ([getattr(training, "blocker")] if getattr(training, "blocker", None)
                         else []),
        }

    return result


def _training_plan_not_evaluated() -> dict[str, Any]:
    return {
        "status": "not_evaluated",
        "planner_training_ready": False,
        "trainer_invoked": False,
        "provider_requests_performed": False,
        "writes_performed": False,
        "blockers": ["readiness_preflight_not_run"],
    }


def _record_cycle_side_effects(activity: dict[str, bool] | None, *items: Any) -> None:
    if activity is None:
        return
    for item in items:
        if (isinstance(item, dict)
                and item.get("writes_or_network_requests_performed") is True):
            activity["may_have_occurred"] = True
            return


def _run_cycle(args: argparse.Namespace, *, now_utc: datetime,
               activity: dict[str, bool] | None = None) -> dict[str, Any]:
    offline_only = getattr(args, "offline_only", False) is True
    provider_execute = bool(args.execute and not offline_only)
    issue_time_utc, run_time_utc = _scheduled_times(args, now_utc)
    due = _due_archives(now_utc)
    outcomes = []
    for archive_id, _cycle in due:
        outcome = _outcome_stage(archive_id, execute=provider_execute)
        outcomes.append(outcome)
        _record_cycle_side_effects(activity, outcome)
    tried_evidence = {
        (item["archive_id"], item["snapshot_id"])
        for item in outcomes
        if isinstance(item.get("snapshot_id"), str)
    }
    evidence_jobs = _pending_evidence_jobs(excluded=tried_evidence)
    evidence = []
    for job in evidence_jobs:
        item = (_evidence_stage(job, execute=args.execute)
                if job.get("status") == "pending_evidence" else {
             **job,
             "labels_assigned": False,
             "training_ready": False,
             "trainer_invoked": False,
             "writes_or_network_requests_performed": False,
         })
        evidence.append(item)
        _record_cycle_side_effects(activity, item)
    viirs_args = argparse.Namespace(**vars(args))
    viirs_args.execute = provider_execute
    if offline_only:
        viirs_args.download_viirs = False
    viirs = _viirs_stage(viirs_args, now_utc=now_utc, activity=activity)
    _record_cycle_side_effects(activity, viirs)
    collect_args = argparse.Namespace(
        gold_run_id=args.gold_run_id,
        issue_time_utc=issue_time_utc,
        run_time_utc=run_time_utc,
        forecast_hours=args.forecast_hours,
        execute=provider_execute,
    )
    collection = _find_existing_collection(
        args.gold_run_id, issue_time_utc, run_time_utc, args.forecast_hours,
        execute=args.execute,
    )
    if collection is None:
        try:
            collection = pipeline.collect(collect_args)
            if offline_only:
                collection["status"] = "offline_only_provider_stage_skipped"
                collection["provider_stage_skipped"] = True
        except Exception as error:
            collection = {
                "status": "collection_stage_failed",
                "error": f"{type(error).__name__}:{str(error)[:160]}",
                "training_ready": False,
                "writes_or_network_requests_performed": bool(
                    getattr(error, "side_effects_may_have_occurred", False)
                ),
            }
    _record_cycle_side_effects(activity, collection)

    bad_outcomes = any(
        item.get("status") in {
            "outcome_capture_failed", "outcome_stage_failed", "observation_evidence_failed"
        }
        for item in outcomes
    ) or any(item.get("status") in {
        "observation_evidence_failed", "evidence_verification_failed"
    } for item in evidence)
    collection_failed = collection.get("status") in {
        "source_catalog_registration_failed",
        "source_collection_failed",
        "source_complete_candidate_blocked_by_readiness",
        "candidate_build_failed",
        "existing_archive_candidate_missing",
        "existing_archive_candidate_invalid",
        "existing_archive_candidate_rebuild_failed",
        "collection_stage_failed",
    }
    viirs_failed = viirs.get("status") == "partial"
    auto_train_requested = bool(args.execute and getattr(args, "auto_train", False))
    training_plan = _training_plan_summary(auto_train=auto_train_requested)
    if (activity is not None and (
            training_plan.get("provider_requests_performed") is True
            or training_plan.get("writes_performed") is True
            or training_plan.get("trainer_invoked") is True)):
        activity["may_have_occurred"] = True
    training_plan_failed = training_plan.get("status") in {
        "unavailable", "contract_violation", "training_failed", "review_required"
    }
    overall_status = (
        "partial" if bad_outcomes or collection_failed or viirs_failed or training_plan_failed
        else "complete"
    )
    side_effects = any(
        item.get("writes_or_network_requests_performed") is True
        for item in outcomes
    ) or any(item.get("writes_or_network_requests_performed") is True
             for item in evidence) or collection.get("writes_or_network_requests_performed") is True
    side_effects = side_effects or viirs.get("writes_or_network_requests_performed") is True
    side_effects = side_effects or (
        training_plan.get("provider_requests_performed") is True
        or training_plan.get("writes_performed") is True
        or training_plan.get("trainer_invoked") is True
    )
    return {
        "schema_version": 1,
        "cycle_id": "cycle_" + now_utc.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8],
        "created_at_utc": now_utc.isoformat(),
        "status": "dry_run" if not args.execute else overall_status,
        "mode": (
            "offline_execute" if args.execute and offline_only
            else "execute" if args.execute else "dry_run"
        ),
        "offline_only": offline_only,
        "provider_calls_suppressed": offline_only,
        "outcomes_due": len(due),
        "outcomes": outcomes,
        "evidence_due": len(evidence_jobs),
        "observation_evidence": evidence,
        "viirs_archives": viirs,
        "collection": collection,
        "training_plan": training_plan,
        "training_ready": training_plan.get("planner_training_ready") is True,
        "trainer_invoked": training_plan.get("trainer_invoked") is True,
        "auto_train_requested": auto_train_requested,
        "writes_or_network_requests_performed": side_effects,
    }


def _save_result(result: dict[str, Any]) -> Path:
    CYCLE_ROOT.mkdir(parents=True, exist_ok=True)
    path = CYCLE_ROOT / f"{result['cycle_id']}.json"
    temp = path.with_suffix(".json.tmp")
    temp.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(temp, path)
    return path


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", default=vintage_collector.DEFAULT_GOLD_RUN_ID)
    parser.add_argument("--issue-time-utc", help="optional explicit UTC decision time")
    parser.add_argument("--run-time-utc", help="optional explicit UTC model initialization")
    parser.add_argument("--issue-lead-minutes", type=int, default=90,
                        help="minutes after invocation for the decision time (default: 90)")
    parser.add_argument("--model-run-delay-hours", type=int, default=8,
                        help="age a model run by at least this many hours before selecting its 6-hour cycle")
    parser.add_argument("--forecast-hours", type=int, default=72)
    parser.add_argument("--download-viirs", action="store_true",
                        help="download raw VIIRS granules for due vintages; requires NASA_EARTHDATA_DOWNLOAD_TOKEN")
    parser.add_argument("--auto-train", action="store_true",
                        help="with --execute, fit a ready settled-label bundle or reconcile a verified published run's holdout reservation")
    parser.add_argument("--offline-only", action="store_true",
                        help="suppress provider-backed outcome, weather, and VIIRS stages; with --execute, process only local artifacts and save a local cycle audit")
    parser.add_argument("--viirs-max-total-bytes", type=int,
                        default=viirs_archiver.DEFAULT_MAX_TOTAL_BYTES,
                        help="maximum raw VIIRS bytes per source vintage (default: 10 GiB)")
    parser.add_argument("--execute", action="store_true",
                        help="fetch due FIRMS/VIIRS inventories and a new weather vintage; write immutable archives")
    return parser


def _commit_catalog_cursor_after_audit(result: dict[str, Any]) -> None:
    """Commit only a catalog page already represented by an atomic cycle audit."""
    viirs = result.get("viirs_archives")
    if not isinstance(viirs, dict):
        return
    commit = viirs.get("catalog_cursor_commit")
    if not isinstance(commit, dict) or commit.get("status") != "pending":
        return
    cursor = commit.get("cursor_after")
    epoch = commit.get("epoch_after")
    try:
        operational_catalog.commit_worker_cursor(
            cursor, epoch_max_sequence=epoch, root=ROOT
        )
        commit["status"] = "committed"
        commit["committed_at_utc"] = datetime.now(UTC).isoformat()
    except Exception as error:
        commit["status"] = "failed"
        commit["error"] = f"{type(error).__name__}:{str(error)[:120]}"
        viirs["status"] = "partial"
        blockers = viirs.setdefault("blockers", [])
        if isinstance(blockers, list) and "viirs_catalog_cursor_commit_failed" not in blockers:
            blockers.append("viirs_catalog_cursor_commit_failed")
        result["status"] = "partial"


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    side_effects_may_have_occurred = False
    side_effect_activity = {"may_have_occurred": False}
    try:
        if args.download_viirs and not args.execute:
            raise ValueError("download_viirs_requires_execute")
        if args.download_viirs and args.offline_only:
            raise ValueError("download_viirs_conflicts_with_offline_only")
        if args.auto_train and not args.execute:
            raise ValueError("auto_train_requires_execute")
        now_utc = datetime.now(UTC)
        if args.execute:
            side_effect_activity["may_have_occurred"] = True
            with _cycle_lock():
                result = _run_cycle(args, now_utc=now_utc,
                                    activity=side_effect_activity)
                side_effects_may_have_occurred = (
                    result.get("writes_or_network_requests_performed") is True
                )
                if not side_effects_may_have_occurred:
                    side_effects_may_have_occurred = True
                side_effect_activity["may_have_occurred"] = side_effects_may_have_occurred
                result["writes_or_network_requests_performed"] = side_effects_may_have_occurred
                audit_path = _save_result(result)
                result["audit_path"] = str(audit_path)
                _commit_catalog_cursor_after_audit(result)
                if result.get("viirs_archives", {}).get("catalog_cursor_commit", {}).get(
                    "status"
                ) in {"committed", "failed"}:
                    audit_path = _save_result(result)
                    result["audit_path"] = str(audit_path)
        else:
            result = _run_cycle(args, now_utc=now_utc,
                                activity=side_effect_activity)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
        return 1 if result.get("status") == "partial" else 0
    except Exception as error:
        side_effects_may_have_occurred = (
            side_effects_may_have_occurred
            or side_effect_activity["may_have_occurred"]
            or getattr(error, "side_effects_may_have_occurred", False) is True
        )
        print(json.dumps({
            "status": "failed",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "trainer_invoked": False,
            "writes_or_network_requests_performed": side_effects_may_have_occurred,
            "side_effects_may_have_occurred": side_effects_may_have_occurred,
        }, ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
