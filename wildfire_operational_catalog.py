"""Read-only planning and explicit SQLite indexing for operational archives.

This module is deliberately standalone. Archive manifests remain authoritative;
the SQLite file is a rebuildable index for bounded worker pagination. Read APIs
never create the catalog. Writers are explicit APIs, and the CLI only writes
when ``backfill --execute`` is supplied.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from wildfire_gold_reference import gold_reference_pins as verify_gold_reference_pins


ROOT = Path(__file__).resolve().parent
UTC = timezone.utc
SCHEMA_VERSION = 1
MAX_PAGE_SIZE = 1_000
MAX_RESERVATION_REPORT_ROWS = 20
MAX_CAPTURE_IDENTITY_SCAN_ROWS = 100
CAPTURE_IDENTITY_INDEX_VERSION = 1
CAPTURE_IDENTITY_INDEX_STATE_KEY = "source_capture_identity_index_state"
MAX_SOURCE_MANIFEST_BYTES = 1024 * 1024
MAX_VIIRS_MANIFEST_BYTES = 32 * 1024 * 1024
MAX_IDENTITY_RECONCILIATION_BYTES = 64 * 1024
SOURCE_IDENTITY_RECONCILIATION_VERSION = 1
SOURCE_IDENTITY_RECONCILIATION_ROOT = "data/wildfire_refresh/identity_reconciliations"
RECONCILABLE_GOLD_PIN_FIELDS = frozenset({
    "gold_manifest_sha256", "grid_path", "grid_sha256",
})
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
SHA256_RE = re.compile(r"[0-9a-fA-F]{64}\Z")
SOURCE_STATUSES = {"running", "complete", "failed", "partial"}
VIIRS_STATUSES = {"running", "inventory_complete", "complete", "partial", "failed"}
RETRY_STATES = {"pending", "retry_wait", "complete", "held"}
REVIEW_STATES = {"none", "required", "resolved"}
CAPTURE_IDENTITY_FIELDS = (
    "issue_time_utc",
    "run_time_utc",
    "forecast_hours_requested",
    "weather_model",
    "gold_run_id",
    "weather_reference_sha256",
    "gold_manifest_sha256",
    "grid_path",
    "grid_sha256",
    "weather_parameter_fingerprint",
    "firms_availability_endpoint_template",
)
CAPTURE_CORE_FIELDS = CAPTURE_IDENTITY_FIELDS[:9]


class CatalogError(ValueError):
    """A catalog path, schema, or record failed validation."""


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS source_archives (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    archive_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    manifest_sha256 TEXT,
    target_end_utc TEXT,
    created_at_utc TEXT,
    retry_state TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_utc TEXT,
    review_state TEXT NOT NULL,
    review_reason TEXT,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS ix_source_due
    ON source_archives(status, retry_state, review_state, target_end_utc, next_retry_utc, sequence);
CREATE INDEX IF NOT EXISTS ix_source_target_end
    ON source_archives(target_end_utc, sequence);

CREATE TABLE IF NOT EXISTS source_capture_identity_index (
    archive_id TEXT PRIMARY KEY,
    capture_key_sha256 TEXT,
    capture_core_sha256 TEXT,
    identity_state TEXT NOT NULL CHECK (identity_state IN ('keyed','legacy_core','incomplete')),
    target_end_utc TEXT,
    manifest_sha256 TEXT,
    FOREIGN KEY (archive_id) REFERENCES source_archives(archive_id)
);
CREATE INDEX IF NOT EXISTS ix_source_capture_key
    ON source_capture_identity_index(capture_key_sha256, archive_id);
CREATE INDEX IF NOT EXISTS ix_source_capture_core
    ON source_capture_identity_index(capture_core_sha256, archive_id);
CREATE INDEX IF NOT EXISTS ix_source_capture_target
    ON source_capture_identity_index(target_end_utc, identity_state, archive_id);

CREATE TABLE IF NOT EXISTS viirs_snapshots (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    archive_id TEXT NOT NULL,
    source_manifest_sha256 TEXT NOT NULL,
    status TEXT NOT NULL,
    manifest_sha256 TEXT,
    target_end_utc TEXT,
    created_at_utc TEXT,
    retry_state TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_utc TEXT,
    review_state TEXT NOT NULL,
    review_reason TEXT,
    last_error TEXT,
    FOREIGN KEY (archive_id) REFERENCES source_archives(archive_id)
);
CREATE INDEX IF NOT EXISTS ix_viirs_source
    ON viirs_snapshots(archive_id, source_manifest_sha256, sequence);

CREATE TABLE IF NOT EXISTS worker_state (
    state_key TEXT PRIMARY KEY,
    state_value TEXT NOT NULL
);
"""


def _workspace_root(root: Path | str | None) -> Path:
    if root is None:
        resolved = ROOT.resolve()
        if resolved.drive.casefold() != "d:":
            raise CatalogError("default_catalog_requires_d_drive_workspace")
    else:
        resolved = Path(root).resolve()
    if not resolved.is_dir():
        raise CatalogError("workspace_root_invalid")
    return resolved


def _under_root(path: Path | str, root: Path, field: str) -> Path:
    raw = Path(path)
    if not raw.is_absolute():
        raw = root / raw
    if raw.is_symlink():
        raise CatalogError(f"{field}_symlink_rejected")
    resolved = raw.resolve()
    if resolved == root or not resolved.is_relative_to(root):
        raise CatalogError(f"{field}_path_outside_workspace")
    return resolved


def resolve_database_path(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
) -> Path:
    """Return the confined catalog location without creating it."""
    workspace = _workspace_root(root)
    proposed = (Path(db_path) if db_path is not None else
                workspace / "data" / "wildfire_refresh" / "operational_cycles"
                / "operational_catalog.sqlite3")
    return _under_root(proposed, workspace, "catalog_database")


def _archive_root(
    workspace: Path, archive_root: Path | str | None, default_relative: str, field: str,
) -> Path:
    proposed = Path(archive_root) if archive_root is not None else workspace / default_relative
    resolved = _under_root(proposed, workspace, field)
    if resolved.exists() and not resolved.is_dir():
        raise CatalogError(f"{field}_not_directory")
    return resolved


def _source_identity_reconciliation_root(workspace: Path) -> Path:
    proposed = workspace / SOURCE_IDENTITY_RECONCILIATION_ROOT
    cursor = workspace
    for part in Path(SOURCE_IDENTITY_RECONCILIATION_ROOT).parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise CatalogError("source_identity_reconciliation_root_symlink_rejected")
    return _archive_root(
        workspace, proposed, SOURCE_IDENTITY_RECONCILIATION_ROOT,
        "source_identity_reconciliation_root",
    )


def _safe_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not SAFE_ID_RE.fullmatch(value):
        raise CatalogError(f"{field}_invalid")
    return value


def _sha256(value: Any, field: str, *, allow_none: bool = False) -> str | None:
    if allow_none and value is None:
        return None
    if not isinstance(value, str) or not SHA256_RE.fullmatch(value):
        raise CatalogError(f"{field}_invalid")
    return value.lower()


def _utc_text(value: Any, field: str, *, allow_none: bool = False) -> str | None:
    if allow_none and value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError as error:
            raise CatalogError(f"{field}_invalid") from error
    else:
        raise CatalogError(f"{field}_invalid")
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise CatalogError(f"{field}_must_be_utc")
    return parsed.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _initial_work_state(status: str, *, snapshot: bool) -> tuple[str, int, str, str | None]:
    if snapshot:
        if status in {"complete", "inventory_complete"}:
            return "complete", 0, "none", None
        if status in {"partial", "failed"}:
            return "held", 0, "required", f"viirs_snapshot_{status}"
        return "held", 0, "none", None
    if status == "complete":
        return "pending", 0, "none", None
    if status in {"failed", "partial"}:
        return "held", 0, "required", f"source_capture_{status}"
    return "held", 0, "none", None


def _read_raw_source_manifest(
    workspace: Path, source_root: Path, archive_id: str,
) -> tuple[Path, dict[str, Any], bytes, str]:
    safe_id = _safe_id(archive_id, "archive_id")
    if source_root.is_symlink():
        raise CatalogError("archive_root_symlink_rejected")
    resolved_root = source_root.resolve()
    if (resolved_root == workspace or not resolved_root.is_relative_to(workspace)
            or not resolved_root.is_dir()):
        raise CatalogError("archive_root_invalid")
    candidate = source_root / safe_id
    if candidate.is_symlink():
        raise CatalogError("archive_directory_symlink_rejected")
    try:
        resolved_dir = candidate.resolve(strict=True)
    except OSError as error:
        raise CatalogError("archive_directory_missing") from error
    if (resolved_dir == resolved_root or not resolved_dir.is_relative_to(resolved_root)
            or not resolved_dir.is_dir()):
        raise CatalogError("archive_directory_path_invalid")
    manifest_candidate = resolved_dir / "manifest.json"
    if manifest_candidate.is_symlink():
        raise CatalogError("manifest_symlink_rejected")
    try:
        manifest_path = manifest_candidate.resolve(strict=True)
    except OSError as error:
        raise CatalogError("manifest_missing") from error
    if not manifest_path.is_relative_to(resolved_dir) or not manifest_path.is_file():
        raise CatalogError("manifest_path_invalid")
    try:
        if manifest_path.stat().st_size > MAX_SOURCE_MANIFEST_BYTES:
            raise CatalogError("manifest_too_large")
        body = manifest_path.read_bytes()
    except OSError as error:
        raise CatalogError("manifest_unreadable") from error
    if len(body) > MAX_SOURCE_MANIFEST_BYTES:
        raise CatalogError("manifest_too_large")
    try:
        manifest = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CatalogError("manifest_invalid_json") from error
    if not isinstance(manifest, dict):
        raise CatalogError("manifest_invalid_shape")
    if manifest.get("archive_id") != safe_id:
        raise CatalogError("manifest_identity_mismatch")
    return manifest_path, manifest, body, hashlib.sha256(body).hexdigest()


def _load_source_identity_reconciliation(
    workspace: Path, archive_id: str, manifest: dict[str, Any], manifest_sha256: str,
    *, verify_gold_assets: bool = True,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    reconciliation_root = _source_identity_reconciliation_root(workspace)
    if not reconciliation_root.exists():
        return None, None
    sidecar_path = reconciliation_root / f"{archive_id}.json"
    if sidecar_path.is_symlink():
        raise CatalogError("source_identity_reconciliation_symlink_rejected")
    if not sidecar_path.exists():
        return None, None
    try:
        resolved_sidecar = sidecar_path.resolve(strict=True)
        if (resolved_sidecar == reconciliation_root.resolve()
                or not resolved_sidecar.is_relative_to(reconciliation_root.resolve())
                or not resolved_sidecar.is_file()):
            raise CatalogError("source_identity_reconciliation_path_invalid")
        if resolved_sidecar.stat().st_size > MAX_IDENTITY_RECONCILIATION_BYTES:
            raise CatalogError("source_identity_reconciliation_too_large")
        sidecar_bytes = resolved_sidecar.read_bytes()
    except OSError as error:
        raise CatalogError("source_identity_reconciliation_unavailable") from error
    if len(sidecar_bytes) > MAX_IDENTITY_RECONCILIATION_BYTES:
        raise CatalogError("source_identity_reconciliation_too_large")
    try:
        sidecar = json.loads(sidecar_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CatalogError("source_identity_reconciliation_invalid_json") from error
    required_keys = {
        "schema_version", "reconciliation_status", "archive_id",
        "source_manifest_sha256", "source_status", "gold_run_id",
        "weather_points_path", "weather_points_sha256", "identity_pins",
        "created_at_utc",
    }
    if not isinstance(sidecar, dict) or set(sidecar) != required_keys:
        raise CatalogError("source_identity_reconciliation_shape_invalid")
    if (sidecar.get("schema_version") != SOURCE_IDENTITY_RECONCILIATION_VERSION
            or sidecar.get("reconciliation_status") != "verified"
            or sidecar.get("archive_id") != archive_id):
        raise CatalogError("source_identity_reconciliation_identity_invalid")
    if sidecar.get("source_manifest_sha256") != manifest_sha256:
        raise CatalogError("source_identity_reconciliation_manifest_hash_mismatch")
    if sidecar.get("source_status") != manifest.get("status"):
        raise CatalogError("source_identity_reconciliation_source_status_mismatch")
    if manifest.get("status") != "failed" or manifest.get("artifacts") != []:
        raise CatalogError("source_identity_reconciliation_source_not_eligible")
    _utc_text(sidecar.get("created_at_utc"), "reconciliation_created_at_utc")

    gold_reference = manifest.get("gold_reference")
    if not isinstance(gold_reference, dict):
        raise CatalogError("source_identity_reconciliation_gold_reference_missing")
    gold_run_id = _safe_id(gold_reference.get("gold_run_id"), "gold_run_id")
    points_path = gold_reference.get("weather_points_path")
    points_sha256 = _sha256(
        gold_reference.get("weather_points_sha256"), "weather_reference_sha256"
    )
    if (sidecar.get("gold_run_id") != gold_run_id
            or sidecar.get("weather_points_path") != points_path
            or sidecar.get("weather_points_sha256") != points_sha256):
        raise CatalogError("source_identity_reconciliation_gold_reference_mismatch")
    expected_weather_path = (
        Path("data") / "wildfire_risk" / gold_run_id / "silver" / "era5_daily.parquet"
    ).as_posix()
    if not isinstance(points_path, str) or points_path.replace("\\", "/") != expected_weather_path:
        raise CatalogError("source_identity_reconciliation_weather_path_invalid")

    pins = sidecar.get("identity_pins")
    if not isinstance(pins, dict) or set(pins) != RECONCILABLE_GOLD_PIN_FIELDS:
        raise CatalogError("source_identity_reconciliation_pins_shape_invalid")
    try:
        gold_manifest_sha256 = _sha256(
            pins.get("gold_manifest_sha256"), "gold_manifest_sha256"
        )
        grid_sha256 = _sha256(pins.get("grid_sha256"), "grid_sha256")
    except CatalogError as error:
        raise CatalogError("source_identity_reconciliation_gold_pins_invalid") from error
    expected_grid_path = (
        Path("data") / "wildfire_risk" / gold_run_id / "gold" / "grid_5000m.parquet"
    ).as_posix()
    if pins.get("grid_path") != expected_grid_path:
        raise CatalogError("source_identity_reconciliation_grid_path_invalid")
    normalized_pins = {
        "gold_manifest_sha256": gold_manifest_sha256,
        "grid_path": expected_grid_path,
        "grid_sha256": grid_sha256,
    }
    if verify_gold_assets:
        try:
            verified_pins = verify_gold_reference_pins(
                gold_run_id, points_path, points_sha256, root=workspace,
            )
        except (OSError, TypeError, ValueError) as error:
            raise CatalogError("source_identity_reconciliation_gold_verification_failed") from error
    else:
        verified_pins = normalized_pins
    if pins != verified_pins:
        raise CatalogError("source_identity_reconciliation_gold_pins_mismatch")

    current_identity = _source_capture_identity(manifest)
    missing = {
        field for field in CAPTURE_CORE_FIELDS if current_identity.get(field) is None
    }
    if not missing or not missing.issubset(RECONCILABLE_GOLD_PIN_FIELDS):
        raise CatalogError("source_identity_reconciliation_fields_not_reconcilable")
    for field in RECONCILABLE_GOLD_PIN_FIELDS:
        existing = gold_reference.get(field)
        if existing not in (None, "", pins[field]):
            raise CatalogError("source_identity_reconciliation_conflicting_source_pin")

    reconciled_manifest = copy.deepcopy(manifest)
    reconciled_reference = reconciled_manifest.get("gold_reference")
    if not isinstance(reconciled_reference, dict):
        raise CatalogError("source_identity_reconciliation_gold_reference_missing")
    for field in missing:
        reconciled_reference[field] = pins[field]
    reconciled_identity = _source_capture_identity(reconciled_manifest)
    if (reconciled_identity.get("identity_state") != "legacy_core"
            or any(reconciled_identity.get(field) is None for field in CAPTURE_CORE_FIELDS)):
        raise CatalogError("source_identity_reconciliation_incomplete_after_verification")
    return reconciled_manifest, {
        "status": "verified_sidecar" if verify_gold_assets else "stored_sidecar_not_rechecked",
        "sidecar_sha256": hashlib.sha256(sidecar_bytes).hexdigest(),
        "gold_assets_rechecked": verify_gold_assets,
    }


def _manifest_record(
    workspace: Path, archive_root: Path, archive_id: str, *, snapshot: bool,
    expected_source_records: dict[str, dict[str, Any]] | None = None,
    verify_gold_assets: bool = True,
) -> dict[str, Any]:
    field = "viirs_run_id" if snapshot else "archive_id"
    safe_id = _safe_id(archive_id, field)
    if archive_root.is_symlink():
        raise CatalogError("archive_root_symlink_rejected")
    resolved_root = archive_root.resolve()
    if (resolved_root == workspace or not resolved_root.is_relative_to(workspace)
            or not resolved_root.is_dir()):
        raise CatalogError("archive_root_invalid")
    candidate = archive_root / safe_id
    if candidate.is_symlink():
        raise CatalogError("archive_directory_symlink_rejected")
    try:
        resolved_dir = candidate.resolve(strict=True)
    except OSError as error:
        raise CatalogError("archive_directory_missing") from error
    if (resolved_dir == resolved_root or not resolved_dir.is_relative_to(resolved_root)
            or not resolved_dir.is_dir()):
        raise CatalogError("archive_directory_path_invalid")
    manifest_candidate = resolved_dir / "manifest.json"
    if manifest_candidate.is_symlink():
        raise CatalogError("manifest_symlink_rejected")
    try:
        manifest_path = manifest_candidate.resolve(strict=True)
    except OSError as error:
        raise CatalogError("manifest_missing") from error
    if not manifest_path.is_relative_to(resolved_dir) or not manifest_path.is_file():
        raise CatalogError("manifest_path_invalid")
    max_bytes = MAX_VIIRS_MANIFEST_BYTES if snapshot else MAX_SOURCE_MANIFEST_BYTES
    try:
        if manifest_path.stat().st_size > max_bytes:
            raise CatalogError("manifest_too_large")
        body = manifest_path.read_bytes()
    except OSError as error:
        raise CatalogError("manifest_unreadable") from error
    if len(body) > max_bytes:
        raise CatalogError("manifest_too_large")
    try:
        manifest = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CatalogError("manifest_invalid_json") from error
    if not isinstance(manifest, dict):
        raise CatalogError("manifest_invalid_shape")
    actual_id = manifest.get("run_id" if snapshot else "archive_id")
    if actual_id != safe_id:
        raise CatalogError("manifest_identity_mismatch")
    manifest_hash = hashlib.sha256(body).hexdigest()
    created = _utc_text(manifest.get("created_at_utc"), "created_at_utc", allow_none=True)
    if snapshot:
        source_plan = manifest.get("source_plan")
        if not isinstance(source_plan, dict):
            raise CatalogError("snapshot_source_plan_invalid")
        source_id = _safe_id(source_plan.get("archive_id"), "source_archive_id")
        source_hash = _sha256(
            source_plan.get("source_archive_manifest_sha256"), "source_manifest_sha256"
        )
        assert source_hash is not None
        status = manifest.get("status")
        if not isinstance(status, str) or status not in VIIRS_STATUSES:
            raise CatalogError("snapshot_status_invalid")
        target_end = _utc_text(
            source_plan.get("target_end_exclusive_utc"), "target_end_exclusive_utc"
        )
        if expected_source_records is not None:
            source_record = expected_source_records.get(source_id)
            if source_record is None or source_record.get("status") != "complete":
                raise CatalogError("snapshot_source_not_complete")
            if source_record.get("manifest_sha256") != source_hash:
                raise CatalogError("snapshot_source_manifest_hash_mismatch")
            if source_record.get("target_end_utc") != target_end:
                raise CatalogError("snapshot_source_target_end_mismatch")
        return {
            "run_id": safe_id,
            "archive_id": source_id,
            "source_manifest_sha256": source_hash,
            "status": status,
            "manifest_sha256": manifest_hash,
            "target_end_utc": target_end,
            "created_at_utc": created,
        }
    status = manifest.get("status")
    if not isinstance(status, str) or status not in SOURCE_STATUSES:
        raise CatalogError("source_status_invalid")
    target_value = manifest.get("target_end_exclusive_utc")
    target_end = _utc_text(
        target_value, "target_end_exclusive_utc", allow_none=target_value is None
    )
    if status == "complete" and target_end is None:
        raise CatalogError("complete_source_target_end_missing")
    identity_manifest, reconciliation = _load_source_identity_reconciliation(
        workspace, safe_id, manifest, manifest_hash,
        verify_gold_assets=verify_gold_assets,
    )
    identity_manifest = identity_manifest if identity_manifest is not None else manifest
    record = {
        "archive_id": safe_id,
        "status": status,
        "manifest_sha256": manifest_hash,
        "target_end_utc": target_end,
        "created_at_utc": created,
        "capture_identity": _source_capture_identity(identity_manifest),
    }
    if reconciliation is not None:
        record["capture_identity_reconciliation"] = reconciliation
    return record


def _source_capture_identity(manifest: dict[str, Any]) -> dict[str, Any]:
    weather = manifest.get("weather")
    weather = weather if isinstance(weather, dict) else {}
    gold = manifest.get("gold_reference")
    gold = gold if isinstance(gold, dict) else {}
    raw_horizon = weather.get("forecast_hours_requested")
    horizon = (
        raw_horizon if isinstance(raw_horizon, int) and not isinstance(raw_horizon, bool)
        and raw_horizon > 0 else None
    )
    capture_key = _sha256(
        manifest.get("capture_key_sha256"), "capture_key_sha256", allow_none=True
    )
    planned_parameter_fingerprint = _sha256(
        weather.get("parameter_fingerprint"),
        "weather_parameter_fingerprint", allow_none=True,
    )
    actual_parameter_fingerprint = _sha256(
        weather.get("request_fingerprint"),
        "weather_request_fingerprint", allow_none=True,
    )
    if (planned_parameter_fingerprint is not None
            and actual_parameter_fingerprint is not None
            and planned_parameter_fingerprint != actual_parameter_fingerprint):
        raise CatalogError("source_capture_weather_parameter_fingerprint_mismatch")
    parameter_fingerprint = planned_parameter_fingerprint or actual_parameter_fingerprint
    firms = manifest.get("firms_availability")
    firms = firms if isinstance(firms, dict) else {}
    identity = {
        "issue_time_utc": _utc_text(
            manifest.get("issue_time_utc"), "issue_time_utc", allow_none=True
        ),
        "run_time_utc": _utc_text(
            weather.get("run_initialization_time_utc"),
            "weather_run_initialization_time_utc", allow_none=True,
        ),
        "forecast_hours_requested": horizon,
        "weather_model": _optional_text(weather.get("model")),
        "gold_run_id": _optional_text(gold.get("gold_run_id")),
        "weather_reference_sha256": _sha256(
            gold.get("weather_points_sha256"), "weather_reference_sha256", allow_none=True
        ),
        "gold_manifest_sha256": _sha256(
            gold.get("gold_manifest_sha256"), "gold_manifest_sha256", allow_none=True
        ),
        "grid_path": _optional_text(gold.get("grid_path")),
        "grid_sha256": _sha256(gold.get("grid_sha256"), "grid_sha256", allow_none=True),
        "weather_parameter_fingerprint": parameter_fingerprint,
        "firms_availability_endpoint_template": (
            _optional_text(firms.get("endpoint_template"))
        ),
    }
    identity["core_complete"] = all(identity.get(key) is not None for key in CAPTURE_CORE_FIELDS)
    identity["capture_key_sha256"] = capture_key
    identity["core_identity_sha256"] = (
        source_capture_core_sha256({key: identity[key] for key in CAPTURE_CORE_FIELDS})
        if identity["core_complete"] else None
    )
    identity["identity_state"] = (
        "keyed" if capture_key is not None else
        "legacy_core" if identity["core_complete"] else "incomplete"
    )
    if capture_key is not None:
        if any(identity.get(key) is None for key in CAPTURE_IDENTITY_FIELDS):
            raise CatalogError("source_capture_identity_fields_missing")
        if source_capture_identity_sha256({
            key: identity[key] for key in CAPTURE_IDENTITY_FIELDS
        }) != capture_key:
            raise CatalogError("source_capture_identity_hash_mismatch")
    return identity


def inspect_source_capture_identity(manifest: Any) -> dict[str, Any]:
    """Report identity completeness without persisting or repairing manifest data."""
    if not isinstance(manifest, dict):
        return {
            "identity_state": "unknown",
            "missing_core_fields": list(CAPTURE_CORE_FIELDS),
            "reason": "source_manifest_invalid_shape",
        }
    try:
        identity = _source_capture_identity(manifest)
    except (CatalogError, TypeError, ValueError) as error:
        return {
            "identity_state": "invalid",
            "missing_core_fields": [],
            "reason": str(error)[:120],
        }
    return {
        "identity_state": identity["identity_state"],
        "missing_core_fields": [
            field for field in CAPTURE_CORE_FIELDS if identity.get(field) is None
        ],
    }


def read_source_capture_identity_review(
    archive_id: str, *, root: Path | str | None = None,
    source_root: Path | str | None = None,
    verify_gold_assets: bool = True,
) -> dict[str, Any]:
    """Read identity; callers may skip Gold artifact rehashing for bounded status displays."""
    try:
        workspace = _workspace_root(root)
        archive_path = _archive_root(
            workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
        )
        record = _read_source_record(
            workspace, archive_path, archive_id,
            verify_gold_assets=verify_gold_assets,
        )
    except (CatalogError, OSError, TypeError, ValueError) as error:
        return {
            "status": "unavailable",
            "identity_state": "unknown",
            "missing_core_fields": list(CAPTURE_CORE_FIELDS),
            "reason": str(error)[:160],
        }
    identity = record["capture_identity"]
    reconciliation = record.get("capture_identity_reconciliation")
    reconciled_identity_pins = None
    if isinstance(reconciliation, dict):
        reconciled_identity_pins = {
            field: identity[field] for field in RECONCILABLE_GOLD_PIN_FIELDS
        }
    return {
        "status": "ready" if identity.get("identity_state") != "incomplete" else "incomplete",
        "identity_state": identity.get("identity_state", "unknown"),
        "missing_core_fields": [
            field for field in CAPTURE_CORE_FIELDS if identity.get(field) is None
        ],
        "reconciliation": reconciliation,
        "reconciled_identity_pins": reconciled_identity_pins,
    }


def _optional_text(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def source_capture_identity_sha256(identity: dict[str, Any]) -> str:
    """Hash the canonical, versioned identity for one immutable source capture."""
    if not isinstance(identity, dict) or set(identity) != set(CAPTURE_IDENTITY_FIELDS):
        raise CatalogError("source_capture_identity_shape_invalid")
    payload = json.dumps(
        {"version": 1, "identity": identity}, sort_keys=True,
        separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def source_capture_core_sha256(identity: dict[str, Any]) -> str:
    """Hash the stable issue/run/Gold core used to detect legacy recaptures."""
    if not isinstance(identity, dict) or any(
        identity.get(field) is None for field in CAPTURE_CORE_FIELDS
    ):
        raise CatalogError("source_capture_core_identity_incomplete")
    core = {field: identity[field] for field in CAPTURE_CORE_FIELDS}
    payload = json.dumps(
        {"version": 1, "identity": core}, sort_keys=True,
        separators=(",", ":"), ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _normalize_candidate_capture_identity(identity: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(identity, dict) or set(identity) != set(CAPTURE_IDENTITY_FIELDS):
        raise CatalogError("source_capture_identity_shape_invalid")
    normalized = dict(identity)
    normalized["issue_time_utc"] = _utc_text(identity["issue_time_utc"], "issue_time_utc")
    normalized["run_time_utc"] = _utc_text(identity["run_time_utc"], "run_time_utc")
    horizon = identity["forecast_hours_requested"]
    if isinstance(horizon, bool) or not isinstance(horizon, int) or horizon <= 0:
        raise CatalogError("source_capture_identity_horizon_invalid")
    for field in ("weather_model", "gold_run_id", "grid_path",
                  "firms_availability_endpoint_template"):
        value = identity[field]
        if not isinstance(value, str) or not value.strip():
            raise CatalogError(f"source_capture_identity_{field}_invalid")
    for field in ("weather_reference_sha256", "gold_manifest_sha256", "grid_sha256",
                  "weather_parameter_fingerprint"):
        value = _sha256(identity[field], field)
        assert value is not None
        normalized[field] = value
    normalized["core_identity_sha256"] = source_capture_core_sha256(normalized)
    return normalized


def _capture_core_matches(existing: dict[str, Any], candidate: dict[str, Any]) -> bool:
    return (existing.get("core_complete") is True
            and all(existing.get(field) == candidate.get(field) for field in CAPTURE_CORE_FIELDS))


def _read_source_record(
    workspace: Path, source_root: Path, archive_id: str,
    *, verify_gold_assets: bool = True,
) -> dict[str, Any]:
    return _manifest_record(
        workspace, source_root, archive_id, snapshot=False,
        verify_gold_assets=verify_gold_assets,
    )


def _read_snapshot_record(
    workspace: Path, viirs_root: Path, run_id: str,
    expected_source_records: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    return _manifest_record(
        workspace, viirs_root, run_id, snapshot=True,
        expected_source_records=expected_source_records,
    )


@contextmanager
def _write_connection(path: Path) -> Iterator[sqlite3.Connection]:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise CatalogError("catalog_database_symlink_rejected")
    connection = sqlite3.connect(path, timeout=10.0, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 10000")
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA synchronous = FULL")
    try:
        _ensure_schema(connection)
        yield connection
    except Exception:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        connection.close()


def _ensure_schema(connection: sqlite3.Connection) -> None:
    connection.execute(
        "CREATE TABLE IF NOT EXISTS catalog_meta "
        "(meta_key TEXT PRIMARY KEY, meta_value TEXT NOT NULL)"
    )
    version_row = connection.execute(
        "SELECT meta_value FROM catalog_meta WHERE meta_key = 'schema_version'"
    ).fetchone()
    if version_row is not None and version_row[0] != str(SCHEMA_VERSION):
        raise CatalogError("catalog_schema_version_unsupported")
    identity_version_row = connection.execute(
        "SELECT meta_value FROM catalog_meta "
        "WHERE meta_key='capture_identity_index_version'"
    ).fetchone()
    if (identity_version_row is not None
            and identity_version_row[0] != str(CAPTURE_IDENTITY_INDEX_VERSION)):
        raise CatalogError("capture_identity_index_version_unsupported")
    connection.executescript(_SCHEMA_SQL)
    connection.execute(
        "INSERT OR IGNORE INTO catalog_meta(meta_key, meta_value) VALUES (?, ?)",
        ("schema_version", str(SCHEMA_VERSION)),
    )
    connection.execute(
        "INSERT OR IGNORE INTO catalog_meta(meta_key, meta_value) VALUES (?, ?)",
        ("capture_identity_index_version", str(CAPTURE_IDENTITY_INDEX_VERSION)),
    )
    state_row = connection.execute(
        "SELECT meta_value FROM catalog_meta WHERE meta_key=?",
        (CAPTURE_IDENTITY_INDEX_STATE_KEY,),
    ).fetchone()
    if state_row is None:
        source_count = connection.execute(
            "SELECT COUNT(*) FROM source_archives"
        ).fetchone()[0]
        initial_state = "ready" if source_count == 0 else "pending"
        connection.execute(
            "INSERT INTO catalog_meta(meta_key,meta_value) VALUES (?,?)",
            (CAPTURE_IDENTITY_INDEX_STATE_KEY, initial_state),
        )


def _read_connection(path: Path) -> sqlite3.Connection | None:
    """Return a read-only connection; a missing database remains missing."""
    if not path.is_file():
        return None
    if path.is_symlink():
        raise CatalogError("catalog_database_symlink_rejected")
    uri = path.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5.0)
    connection.row_factory = sqlite3.Row
    try:
        version_row = connection.execute(
            "SELECT meta_value FROM catalog_meta WHERE meta_key = 'schema_version'"
        ).fetchone()
        if version_row is None or version_row[0] != str(SCHEMA_VERSION):
            raise CatalogError("catalog_schema_version_unsupported")
        return connection
    except Exception:
        connection.close()
        raise


def _capture_identity_index_status(connection: sqlite3.Connection) -> dict[str, Any]:
    source_count: int | None = None
    try:
        version_row = connection.execute(
            "SELECT meta_value FROM catalog_meta WHERE meta_key='capture_identity_index_version'"
        ).fetchone()
        state_row = connection.execute(
            "SELECT meta_value FROM catalog_meta WHERE meta_key=?",
            (CAPTURE_IDENTITY_INDEX_STATE_KEY,),
        ).fetchone()
        source_count = connection.execute(
            "SELECT COUNT(*) FROM source_archives"
        ).fetchone()[0]
        index_count = connection.execute(
            "SELECT COUNT(*) FROM source_capture_identity_index"
        ).fetchone()[0]
    except sqlite3.OperationalError:
        return {"status": "migration_required", "source_count": source_count,
                "indexed_count": None}
    if (version_row is None
            or version_row[0] != str(CAPTURE_IDENTITY_INDEX_VERSION)):
        return {"status": "migration_required", "source_count": source_count,
                "indexed_count": index_count}
    if state_row is None:
        return {"status": "migration_required", "source_count": source_count,
                "indexed_count": index_count}
    incomplete_count = connection.execute(
        "SELECT COUNT(*) FROM source_capture_identity_index "
        "WHERE identity_state='incomplete' OR "
        "(identity_state='keyed' AND (capture_key_sha256 IS NULL OR capture_core_sha256 IS NULL)) "
        "OR (identity_state='legacy_core' AND "
        "(capture_key_sha256 IS NOT NULL OR capture_core_sha256 IS NULL))"
    ).fetchone()[0]
    if incomplete_count:
        return {"status": "blocked", "source_count": source_count,
                "indexed_count": index_count, "incomplete_count": incomplete_count}
    if source_count != index_count:
        return {"status": "incomplete", "source_count": source_count,
                "indexed_count": index_count}
    state = state_row[0]
    if state not in {"ready", "pending", "blocked"}:
        return {"status": "invalid", "source_count": source_count,
                "indexed_count": index_count}
    return {"status": state, "source_count": source_count,
            "indexed_count": index_count}


def read_capture_identity_index_status(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Read catalog identity-index health without creating or migrating SQLite."""
    try:
        workspace = _workspace_root(root)
        path = resolve_database_path(root=workspace, db_path=db_path)
        connection = _read_connection(path)
    except (CatalogError, OSError, sqlite3.Error, ValueError) as error:
        return {"status": "unavailable", "reason": type(error).__name__}
    if connection is None:
        return {"status": "catalog_missing"}
    try:
        return _capture_identity_index_status(connection)
    except (CatalogError, OSError, sqlite3.Error, ValueError) as error:
        return {"status": "unavailable", "reason": type(error).__name__}
    finally:
        connection.close()


def read_running_source_reservations(
    *, limit: int = MAX_RESERVATION_REPORT_ROWS,
    root: Path | str | None = None, db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Read unresolved source-collection reservations without creating the catalog."""
    if (isinstance(limit, bool) or not isinstance(limit, int)
            or not 1 <= limit <= MAX_PAGE_SIZE):
        raise CatalogError("reservation_read_limit_invalid")
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    connection = _read_connection(path)
    if connection is None:
        return {
            "status": "catalog_missing", "count": 0, "rows": [],
            "truncated": False, "limit": limit,
        }
    try:
        count = connection.execute(
            "SELECT COUNT(*) FROM source_archives WHERE status='running'"
        ).fetchone()[0]
        rows = connection.execute(
            "SELECT sequence,archive_id,target_end_utc,created_at_utc,retry_state,"
            "retry_count,review_state,review_reason FROM source_archives "
            "WHERE status='running' ORDER BY sequence LIMIT ?", (limit,),
        ).fetchall()
        return {
            "status": "ready", "count": count,
            "rows": [dict(row) for row in rows],
            "truncated": count > len(rows), "limit": limit,
        }
    finally:
        connection.close()


def read_source_archives_by_target_end(
    target_end_utc: datetime | str, *,
    limit: int = MAX_CAPTURE_IDENTITY_SCAN_ROWS,
    root: Path | str | None = None, db_path: Path | str | None = None,
    source_root: Path | str | None = None,
    capture_identity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Read indexed identities, revalidate selected manifests, and detect catalog gaps."""
    if (isinstance(limit, bool) or not isinstance(limit, int)
            or not 1 <= limit <= MAX_PAGE_SIZE):
        raise CatalogError("capture_identity_read_limit_invalid")
    workspace = _workspace_root(root)
    target_end = _utc_text(target_end_utc, "target_end_utc")
    archive_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    path = resolve_database_path(root=workspace, db_path=db_path)
    candidate_identity = (
        _normalize_candidate_capture_identity(capture_identity)
        if capture_identity is not None else None
    )
    candidate_key = (
        source_capture_identity_sha256({
            field: candidate_identity[field] for field in CAPTURE_IDENTITY_FIELDS
        })
        if candidate_identity is not None else None
    )
    candidate_core = (
        source_capture_core_sha256(candidate_identity)
        if candidate_identity is not None else None
    )
    try:
        entries = [entry for entry in archive_path.iterdir()
                   if entry.is_dir() or entry.is_symlink()] if archive_path.exists() else []
    except OSError as error:
        return {
            "status": "stale", "target_end_utc": target_end,
            "count": 0, "rows": [],
            "issues": [{"archive_id": "", "reason":
                        f"source_archive_root_unreadable:{type(error).__name__}"}],
            "truncated": False, "limit": limit,
        }
    connection = _read_connection(path)
    if connection is None:
        issues = [{"archive_id": entry.name,
                   "reason": "source_archive_catalog_backfill_required"}
                  for entry in entries[:20]]
        return {
            "status": "stale" if entries else "catalog_missing",
            "target_end_utc": target_end, "count": 0, "rows": [],
            "issues": issues, "truncated": len(entries) > 20,
            "unindexed_count": len(entries), "limit": limit,
        }
    try:
        index_state = _capture_identity_index_status(connection)
        if index_state["status"] != "ready":
            return {
                "status": index_state["status"], "target_end_utc": target_end,
                "count": None, "rows": [], "issues": [], "truncated": False,
                "unindexed_count": None, "capture_identity_index": index_state,
                "limit": limit,
            }
        indexed_ids = {row[0] for row in connection.execute(
            "SELECT archive_id FROM source_archives"
        ).fetchall()}
        target_count = connection.execute(
            "SELECT COUNT(*) FROM source_archives WHERE target_end_utc=?", (target_end,)
        ).fetchone()[0]
        join = (
            "SELECT s.sequence,s.archive_id,s.status,s.manifest_sha256,s.target_end_utc,"
            "i.capture_key_sha256,i.capture_core_sha256,i.identity_state,"
            "i.target_end_utc AS indexed_target_end_utc,"
            "i.manifest_sha256 AS indexed_manifest_sha256 "
            "FROM source_archives AS s JOIN source_capture_identity_index AS i "
            "ON i.archive_id=s.archive_id WHERE "
        )
        if candidate_identity is None:
            matching_count = target_count
            where = "i.target_end_utc=?"
            parameters: tuple[Any, ...] = (target_end, limit)
        else:
            where = (
                "i.capture_key_sha256=? OR i.capture_core_sha256=? OR "
                "(i.identity_state='incomplete' AND i.target_end_utc=?)"
            )
            matching_count = connection.execute(
                "SELECT COUNT(*) FROM source_capture_identity_index AS i "
                "WHERE " + where,
                (candidate_key, candidate_core, target_end),
            ).fetchone()[0]
            parameters = (candidate_key, candidate_core, target_end, limit)
        indexed_rows = connection.execute(
            join + where + " ORDER BY s.sequence LIMIT ?", parameters,
        ).fetchall()
    finally:
        connection.close()

    records: list[dict[str, Any]] = []
    issues: list[dict[str, str]] = []
    for entry in entries:
        if entry.is_symlink():
            issues.append({"archive_id": entry.name, "reason": "source_archive_symlink_rejected"})
        elif entry.name not in indexed_ids:
            issues.append({
                "archive_id": entry.name,
                "reason": "source_archive_catalog_backfill_required",
            })
    for indexed in indexed_rows:
        archive_id = indexed["archive_id"]
        try:
            record = _read_source_record(workspace, archive_path, archive_id)
            if any(record.get(key) != indexed[key] for key in (
                "status", "manifest_sha256", "target_end_utc",
            )):
                raise CatalogError("catalog_source_manifest_mismatch")
            identity = record["capture_identity"]
            if any(identity.get(field) != indexed[indexed_field] for field, indexed_field in (
                ("capture_key_sha256", "capture_key_sha256"),
                ("core_identity_sha256", "capture_core_sha256"),
                ("identity_state", "identity_state"),
            )) or record.get("target_end_utc") != indexed["indexed_target_end_utc"] \
                    or record.get("manifest_sha256") != indexed["indexed_manifest_sha256"]:
                raise CatalogError("catalog_source_capture_identity_index_mismatch")
            record["sequence"] = indexed["sequence"]
            records.append(record)
        except Exception as error:
            issues.append({
                "archive_id": str(archive_id)[:120],
                "reason": f"{type(error).__name__}:{str(error)[:120]}",
            })
    return {
        "status": "stale" if issues else "ready",
        "target_end_utc": target_end,
        "count": target_count,
        "matching_count": matching_count,
        "rows": records,
        "issues": issues[:20],
        "truncated": matching_count > len(indexed_rows),
        "unindexed_count": sum(
            1 for entry in entries if entry.is_symlink() or entry.name not in indexed_ids
        ),
        "limit": limit,
    }


def initialize_catalog(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
) -> Path:
    """Explicitly create an empty catalog; read and dry-run APIs never call this."""
    path = resolve_database_path(root=root, db_path=db_path)
    with _write_connection(path):
        pass
    return path


def _upsert_source(connection: sqlite3.Connection, record: dict[str, Any]) -> str:
    archive_id = _safe_id(record["archive_id"], "archive_id")
    status = record["status"]
    manifest_hash = _sha256(record.get("manifest_sha256"), "manifest_sha256", allow_none=True)
    target_end = _utc_text(record.get("target_end_utc"), "target_end_utc", allow_none=True)
    created = _utc_text(record.get("created_at_utc"), "created_at_utc", allow_none=True)
    defaults = _initial_work_state(status, snapshot=False)
    existing = connection.execute(
        "SELECT * FROM source_archives WHERE archive_id = ?", (archive_id,)
    ).fetchone()
    identity = record.get("capture_identity")
    identity = identity if isinstance(identity, dict) else {}
    capture_key = _sha256(
        identity.get("capture_key_sha256"), "capture_key_sha256", allow_none=True
    )
    core_hash = _sha256(
        identity.get("core_identity_sha256"), "capture_core_sha256", allow_none=True
    )
    if capture_key is not None and core_hash is None:
        raise CatalogError("source_capture_core_identity_missing")
    identity_state = (
        "keyed" if capture_key is not None else
        "legacy_core" if core_hash is not None else "incomplete"
    )
    if existing is not None and existing["status"] == "running":
        reservation = connection.execute(
            "SELECT capture_key_sha256,capture_core_sha256,identity_state "
            "FROM source_capture_identity_index WHERE archive_id=?", (archive_id,)
        ).fetchone()
        if reservation is not None and reservation["identity_state"] != "incomplete":
            if (reservation["capture_key_sha256"] != capture_key
                    or reservation["capture_core_sha256"] != core_hash):
                raise CatalogError("source_archive_reservation_capture_identity_mismatch")
    values = (status, manifest_hash, target_end, created)
    if existing is None:
        connection.execute(
            "INSERT INTO source_archives "
            "(archive_id,status,manifest_sha256,target_end_utc,created_at_utc,"
            "retry_state,retry_count,review_state,review_reason) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (archive_id, *values, defaults[0], defaults[1], defaults[2], defaults[3]),
        )
        outcome = "inserted"
    else:
        old_values = tuple(existing[key] for key in (
            "status", "manifest_sha256", "target_end_utc", "created_at_utc"
        ))
        if old_values == values:
            outcome = "unchanged"
        else:
            connection.execute(
                "UPDATE source_archives SET status=?,manifest_sha256=?,target_end_utc=?,"
                "created_at_utc=?,retry_state=?,retry_count=?,next_retry_utc=NULL,"
                "review_state=?,review_reason=?,last_error=NULL WHERE archive_id=?",
                (*values, defaults[0], defaults[1], defaults[2], defaults[3], archive_id),
            )
            outcome = "updated"

    connection.execute(
        "INSERT INTO source_capture_identity_index "
        "(archive_id,capture_key_sha256,capture_core_sha256,identity_state,target_end_utc,manifest_sha256) "
        "VALUES (?,?,?,?,?,?) ON CONFLICT(archive_id) DO UPDATE SET "
        "capture_key_sha256=excluded.capture_key_sha256,"
        "capture_core_sha256=excluded.capture_core_sha256,"
        "identity_state=excluded.identity_state,target_end_utc=excluded.target_end_utc,"
        "manifest_sha256=excluded.manifest_sha256",
        (archive_id, capture_key, core_hash, identity_state, target_end, manifest_hash),
    )
    identity_meta = connection.execute(
        "SELECT meta_value FROM catalog_meta WHERE meta_key=?",
        (CAPTURE_IDENTITY_INDEX_STATE_KEY,),
    ).fetchone()
    if (identity_meta is not None and identity_meta[0] == "ready"
            and identity_state == "incomplete"):
        connection.execute(
            "UPDATE catalog_meta SET meta_value='blocked' WHERE meta_key=?",
            (CAPTURE_IDENTITY_INDEX_STATE_KEY,),
        )
    return outcome


def _upsert_snapshot(connection: sqlite3.Connection, record: dict[str, Any]) -> str:
    run_id = _safe_id(record["run_id"], "viirs_run_id")
    archive_id = _safe_id(record["archive_id"], "archive_id")
    source_hash = _sha256(record.get("source_manifest_sha256"), "source_manifest_sha256")
    manifest_hash = _sha256(record.get("manifest_sha256"), "manifest_sha256", allow_none=True)
    target_end = _utc_text(record.get("target_end_utc"), "target_end_utc")
    created = _utc_text(record.get("created_at_utc"), "created_at_utc", allow_none=True)
    status = record["status"]
    defaults = _initial_work_state(status, snapshot=True)
    parent = connection.execute(
        "SELECT status,manifest_sha256,target_end_utc FROM source_archives "
        "WHERE archive_id = ?", (archive_id,)
    ).fetchone()
    if parent is None or parent["status"] != "complete":
        raise CatalogError("snapshot_source_not_registered_or_complete")
    if parent["manifest_sha256"] != source_hash:
        raise CatalogError("snapshot_source_not_registered_or_changed")
    if parent["target_end_utc"] != target_end:
        raise CatalogError("snapshot_source_target_end_mismatch")
    existing = connection.execute(
        "SELECT * FROM viirs_snapshots WHERE run_id = ?", (run_id,)
    ).fetchone()
    values = (archive_id, source_hash, status, manifest_hash, target_end, created)
    if existing is None:
        connection.execute(
            "INSERT INTO viirs_snapshots "
            "(run_id,archive_id,source_manifest_sha256,status,manifest_sha256,target_end_utc,"
            "created_at_utc,retry_state,retry_count,review_state,review_reason) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, *values, defaults[0], defaults[1], defaults[2], defaults[3]),
        )
        return "inserted"
    old_values = tuple(existing[key] for key in (
        "archive_id", "source_manifest_sha256", "status", "manifest_sha256",
        "target_end_utc", "created_at_utc",
    ))
    if old_values == values:
        return "unchanged"
    connection.execute(
        "UPDATE viirs_snapshots SET archive_id=?,source_manifest_sha256=?,status=?,"
        "manifest_sha256=?,target_end_utc=?,created_at_utc=?,retry_state=?,retry_count=?,"
        "next_retry_utc=NULL,review_state=?,review_reason=?,last_error=NULL WHERE run_id=?",
        (*values, defaults[0], defaults[1], defaults[2], defaults[3], run_id),
    )
    return "updated"


def reserve_source_archive(
    archive_id: str, target_end_utc: datetime | str, *,
    root: Path | str | None = None, db_path: Path | str | None = None,
    source_root: Path | str | None = None, created_at_utc: datetime | str | None = None,
    capture_identity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Reserve a source row before creating its directory or making requests.

    The stable identity is checked inside the same write transaction as the
    reservation, so a concurrent collector cannot pass a stale preflight.
    """
    workspace = _workspace_root(root)
    archive_id = _safe_id(archive_id, "archive_id")
    target_end = _utc_text(target_end_utc, "target_end_utc")
    created = _utc_text(created_at_utc or datetime.now(UTC), "created_at_utc")
    normalized_identity = (
        _normalize_candidate_capture_identity(capture_identity)
        if capture_identity is not None else None
    )
    if normalized_identity is None:
        raise CatalogError("source_capture_identity_required")
    capture_key = source_capture_identity_sha256({
        field: normalized_identity[field] for field in CAPTURE_IDENTITY_FIELDS
    })
    capture_core = source_capture_core_sha256(normalized_identity)
    reservation_identity = {
        **normalized_identity,
        "capture_key_sha256": capture_key,
        "core_identity_sha256": capture_core,
        "identity_state": "keyed",
    }
    source_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    candidate = source_path / archive_id
    if candidate.is_symlink():
        raise CatalogError("source_archive_path_symlink_rejected")
    record = {
        "archive_id": archive_id, "status": "running", "manifest_sha256": None,
        "target_end_utc": target_end, "created_at_utc": created,
        "capture_identity": reservation_identity,
    }
    path = resolve_database_path(root=workspace, db_path=db_path)
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT sequence,status,target_end_utc FROM source_archives WHERE archive_id=?",
            (archive_id,),
        ).fetchone()
        if existing is not None:
            raise CatalogError("source_archive_id_already_reserved")

        running = connection.execute(
            "SELECT archive_id FROM source_archives WHERE status='running' "
            "ORDER BY sequence LIMIT 1"
        ).fetchone()
        if running is not None:
            raise CatalogError(
                f"source_archive_reservation_in_progress:{running['archive_id']}"
            )

        index_state = _capture_identity_index_status(connection)
        if index_state["status"] != "ready":
            raise CatalogError(
                f"source_capture_identity_index_{index_state['status']}"
            )

        indexed_ids = {row[0] for row in connection.execute(
            "SELECT archive_id FROM source_archives"
        ).fetchall()}
        try:
            entries = [entry for entry in source_path.iterdir()
                       if entry.is_dir() or entry.is_symlink()] if source_path.exists() else []
        except OSError as error:
            raise CatalogError("source_archive_root_unreadable") from error
        for entry in entries:
            if entry.is_symlink():
                raise CatalogError("source_archive_symlink_rejected")
            if entry.name not in indexed_ids:
                raise CatalogError(
                    f"source_archive_catalog_backfill_required:{entry.name[:80]}"
                )

        matching_where = (
            "i.capture_key_sha256=? OR i.capture_core_sha256=? OR "
            "(i.identity_state='incomplete' AND i.target_end_utc=?)"
        )
        matching_count = connection.execute(
            "SELECT COUNT(*) FROM source_capture_identity_index AS i WHERE " + matching_where,
            (capture_key, capture_core, target_end),
        ).fetchone()[0]
        if matching_count > MAX_CAPTURE_IDENTITY_SCAN_ROWS:
            raise CatalogError("source_capture_identity_scan_limit_exceeded")
        existing_rows = connection.execute(
            "SELECT s.sequence,s.archive_id,s.status,s.manifest_sha256,s.target_end_utc,"
            "i.capture_key_sha256,i.capture_core_sha256,i.identity_state,"
            "i.target_end_utc AS indexed_target_end_utc,"
            "i.manifest_sha256 AS indexed_manifest_sha256 "
            "FROM source_archives AS s JOIN source_capture_identity_index AS i "
            "ON i.archive_id=s.archive_id WHERE " + matching_where +
            " ORDER BY s.sequence LIMIT ?",
            (capture_key, capture_core, target_end, MAX_CAPTURE_IDENTITY_SCAN_ROWS),
        ).fetchall()
        for indexed in existing_rows:
            try:
                old = _read_source_record(workspace, source_path, indexed["archive_id"])
                if any(old.get(key) != indexed[key] for key in (
                    "status", "manifest_sha256", "target_end_utc",
                )):
                    raise CatalogError("catalog_source_manifest_mismatch")
                old_identity = old["capture_identity"]
                if (old_identity.get("capture_key_sha256") != indexed["capture_key_sha256"]
                        or old_identity.get("core_identity_sha256") != indexed["capture_core_sha256"]
                        or old_identity.get("identity_state") != indexed["identity_state"]
                        or indexed["target_end_utc"] != indexed["indexed_target_end_utc"]
                        or indexed["manifest_sha256"] != indexed["indexed_manifest_sha256"]):
                    raise CatalogError("catalog_source_capture_identity_index_mismatch")
            except Exception as error:
                raise CatalogError("source_capture_identity_catalog_stale") from error
            if indexed["identity_state"] == "incomplete":
                raise CatalogError(
                    f"source_archive_legacy_identity_ambiguous:{indexed['archive_id']}"
                )
            if indexed["capture_key_sha256"] == capture_key:
                raise CatalogError(
                    f"source_archive_capture_already_exists:{indexed['archive_id']}"
                )
            if indexed["capture_core_sha256"] == capture_core:
                raise CatalogError(
                    f"source_archive_capture_requires_explicit_refresh:{indexed['archive_id']}"
                )

        if candidate.exists():
            raise CatalogError("source_archive_path_already_exists")
        _upsert_source(connection, record)
        row = connection.execute(
            "SELECT sequence,status,target_end_utc FROM source_archives WHERE archive_id=?",
            (archive_id,),
        ).fetchone()
        connection.commit()
    return {"status": "reserved", "sequence": row["sequence"], "archive_id": archive_id}


def register_source_archive(
    archive_id: str, *, root: Path | str | None = None,
    db_path: Path | str | None = None, source_root: Path | str | None = None,
) -> dict[str, Any]:
    """Validate a source manifest and upsert its authoritative projection."""
    workspace = _workspace_root(root)
    source_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    record = _read_source_record(workspace, source_path, archive_id)
    path = resolve_database_path(root=workspace, db_path=db_path)
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        outcome = _upsert_source(connection, record)
        row = connection.execute(
            "SELECT sequence FROM source_archives WHERE archive_id=?",
            (record["archive_id"],),
        ).fetchone()
        connection.commit()
    return {"status": outcome, "sequence": row["sequence"],
            "archive_id": record["archive_id"]}


def reserve_viirs_snapshot(
    run_id: str, archive_id: str, source_manifest_sha256: str, *,
    root: Path | str | None = None, db_path: Path | str | None = None,
    source_root: Path | str | None = None, viirs_root: Path | str | None = None,
    target_end_utc: datetime | str, created_at_utc: datetime | str | None = None,
) -> dict[str, Any]:
    """Reserve a VIIRS attempt before provider calls or snapshot directory creation."""
    workspace = _workspace_root(root)
    run_id = _safe_id(run_id, "viirs_run_id")
    archive_id = _safe_id(archive_id, "archive_id")
    source_hash = _sha256(source_manifest_sha256, "source_manifest_sha256")
    assert source_hash is not None
    target_end = _utc_text(target_end_utc, "target_end_utc")
    created = _utc_text(created_at_utc or datetime.now(UTC), "created_at_utc")
    source_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    viirs_path = _archive_root(
        workspace, viirs_root, "data/wildfire_refresh/operational_viirs_swaths", "viirs_root"
    )
    candidate = viirs_path / run_id
    if candidate.is_symlink():
        raise CatalogError("viirs_snapshot_path_symlink_rejected")
    source_record = _read_source_record(workspace, source_path, archive_id)
    if (source_record["status"] != "complete"
            or source_record["manifest_sha256"] != source_hash
            or source_record["target_end_utc"] != target_end):
        raise CatalogError("viirs_reservation_source_mismatch")
    snapshot_record = {
        "run_id": run_id, "archive_id": archive_id,
        "source_manifest_sha256": source_hash, "status": "running",
        "manifest_sha256": None, "target_end_utc": target_end,
        "created_at_utc": created,
    }
    path = resolve_database_path(root=workspace, db_path=db_path)
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT sequence,status,archive_id,source_manifest_sha256,target_end_utc "
            "FROM viirs_snapshots WHERE run_id=?", (run_id,),
        ).fetchone()
        if existing is None:
            if candidate.exists():
                raise CatalogError("viirs_snapshot_path_already_exists")
            _upsert_source(connection, source_record)
            outcome = _upsert_snapshot(connection, snapshot_record)
            row = connection.execute(
                "SELECT sequence,status FROM viirs_snapshots WHERE run_id=?", (run_id,)
            ).fetchone()
        else:
            if (existing["status"] != "running"
                    or existing["archive_id"] != archive_id
                    or existing["source_manifest_sha256"] != source_hash
                    or existing["target_end_utc"] != target_end):
                raise CatalogError("viirs_snapshot_reservation_mismatch")
            outcome = "existing"
            row = existing
        connection.commit()
    return {"status": "reserved" if outcome == "inserted" else "existing_reservation",
            "sequence": row["sequence"], "run_id": run_id}


def register_viirs_snapshot(
    run_id: str, *, root: Path | str | None = None,
    db_path: Path | str | None = None, source_root: Path | str | None = None,
    viirs_root: Path | str | None = None,
) -> dict[str, Any]:
    """Validate a VIIRS manifest and its pinned source before upserting both rows."""
    workspace = _workspace_root(root)
    source_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    viirs_path = _archive_root(
        workspace, viirs_root, "data/wildfire_refresh/operational_viirs_swaths", "viirs_root"
    )
    snapshot_id = _safe_id(run_id, "viirs_run_id")
    snapshot_record = _manifest_record(
        workspace, viirs_path, snapshot_id, snapshot=True
    )
    archive_id = snapshot_record["archive_id"]
    source_record = _read_source_record(workspace, source_path, archive_id)
    if source_record["status"] != "complete":
        raise CatalogError("snapshot_source_not_complete")
    if source_record["manifest_sha256"] != snapshot_record["source_manifest_sha256"]:
        raise CatalogError("snapshot_source_manifest_hash_mismatch")
    if source_record["target_end_utc"] != snapshot_record["target_end_utc"]:
        raise CatalogError("snapshot_source_target_end_mismatch")
    path = resolve_database_path(root=workspace, db_path=db_path)
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        source_outcome = _upsert_source(connection, source_record)
        snapshot_outcome = _upsert_snapshot(connection, snapshot_record)
        row = connection.execute(
            "SELECT sequence FROM viirs_snapshots WHERE run_id=?", (snapshot_id,)
        ).fetchone()
        connection.commit()
    return {"status": snapshot_outcome, "source_status": source_outcome,
            "sequence": row["sequence"], "run_id": snapshot_id}


def _scan_root(
    workspace: Path, archive_root: Path, *, snapshot: bool,
    source_records: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]], int]:
    records: list[dict[str, Any]] = []
    issues: list[dict[str, str]] = []
    scanned = 0
    if not archive_root.exists():
        return records, issues, scanned
    try:
        entries = sorted(archive_root.iterdir(), key=lambda item: item.name)
    except OSError as error:
        return records, [{"archive_id": "", "reason": f"archive_root_unreadable:{type(error).__name__}"}], 0
    for entry in entries:
        if not entry.is_dir() and not entry.is_symlink():
            continue
        scanned += 1
        try:
            if snapshot:
                record = _read_snapshot_record(
                    workspace, archive_root, entry.name, source_records or {}
                )
            else:
                record = _read_source_record(workspace, archive_root, entry.name)
            records.append(record)
        except (CatalogError, OSError, RuntimeError, TypeError) as error:
            issues.append({"archive_id": entry.name, "reason": str(error)[:120]})
    return records, issues, scanned


def plan_source_identity_reconciliation(
    archive_id: str, *, root: Path | str | None = None,
    source_root: Path | str | None = None,
) -> dict[str, Any]:
    """Propose verified Gold pins for a legacy failed source without editing it."""
    workspace = _workspace_root(root)
    safe_archive_id = _safe_id(archive_id, "archive_id")
    sources_root = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    sidecar_root = _source_identity_reconciliation_root(workspace)
    sidecar_path = sidecar_root / f"{safe_archive_id}.json"
    if sidecar_path.is_symlink():
        raise CatalogError("source_identity_reconciliation_symlink_rejected")
    if sidecar_path.exists():
        existing = _read_source_record(workspace, sources_root, safe_archive_id)
        reconciliation = existing.get("capture_identity_reconciliation")
        if (existing["capture_identity"].get("identity_state") == "legacy_core"
                and isinstance(reconciliation, dict)):
            return {
                "status": "already_reconciled",
                "archive_id": safe_archive_id,
                "source_status": existing["status"],
                "manifest_sha256": existing["manifest_sha256"],
                "identity_state": "legacy_core",
                "sidecar_path": sidecar_path.relative_to(workspace).as_posix(),
                "sidecar_sha256": reconciliation.get("sidecar_sha256"),
                "source_manifest_modified": False,
                "catalog_modified": False,
                "provider_requests_performed": False,
            }
        raise CatalogError("source_identity_reconciliation_conflict")

    manifest_path, manifest, manifest_bytes, manifest_sha256 = _read_raw_source_manifest(
        workspace, sources_root, safe_archive_id,
    )
    status = manifest.get("status")
    if status != "failed" or manifest.get("artifacts") != []:
        raise CatalogError("source_identity_reconciliation_source_not_eligible")
    current_identity = _source_capture_identity(manifest)
    missing = {
        field for field in CAPTURE_CORE_FIELDS if current_identity.get(field) is None
    }
    if not missing:
        raise CatalogError("source_identity_reconciliation_not_required")
    if not missing.issubset(RECONCILABLE_GOLD_PIN_FIELDS):
        raise CatalogError("source_identity_reconciliation_fields_not_reconcilable")

    gold_reference = manifest.get("gold_reference")
    if not isinstance(gold_reference, dict):
        raise CatalogError("source_identity_reconciliation_gold_reference_missing")
    gold_run_id = _safe_id(gold_reference.get("gold_run_id"), "gold_run_id")
    weather_points_path = gold_reference.get("weather_points_path")
    if not isinstance(weather_points_path, str) or not weather_points_path.strip():
        raise CatalogError("source_identity_reconciliation_weather_path_invalid")
    weather_points_sha256 = _sha256(
        gold_reference.get("weather_points_sha256"), "weather_reference_sha256"
    )
    try:
        pins = verify_gold_reference_pins(
            gold_run_id, weather_points_path, weather_points_sha256, root=workspace,
        )
    except (OSError, TypeError, ValueError) as error:
        raise CatalogError("source_identity_reconciliation_gold_verification_failed") from error
    for field in RECONCILABLE_GOLD_PIN_FIELDS:
        existing = gold_reference.get(field)
        if existing not in (None, "", pins[field]):
            raise CatalogError("source_identity_reconciliation_conflicting_source_pin")

    candidate = copy.deepcopy(manifest)
    candidate_reference = candidate.get("gold_reference")
    if not isinstance(candidate_reference, dict):
        raise CatalogError("source_identity_reconciliation_gold_reference_missing")
    for field in missing:
        candidate_reference[field] = pins[field]
    proposed_identity = _source_capture_identity(candidate)
    if (proposed_identity.get("identity_state") != "legacy_core"
            or any(proposed_identity.get(field) is None for field in CAPTURE_CORE_FIELDS)):
        raise CatalogError("source_identity_reconciliation_incomplete_after_verification")

    sidecar = {
        "schema_version": SOURCE_IDENTITY_RECONCILIATION_VERSION,
        "reconciliation_status": "verified",
        "archive_id": safe_archive_id,
        "source_manifest_sha256": manifest_sha256,
        "source_status": status,
        "gold_run_id": gold_run_id,
        "weather_points_path": weather_points_path,
        "weather_points_sha256": weather_points_sha256,
        "identity_pins": pins,
        "created_at_utc": datetime.now(UTC).isoformat(),
    }
    return {
        "status": "planned",
        "archive_id": safe_archive_id,
        "source_status": status,
        "manifest_path": manifest_path.relative_to(workspace).as_posix(),
        "source_manifest_sha256": manifest_sha256,
        "source_manifest_bytes": len(manifest_bytes),
        "identity_state_before": current_identity.get("identity_state"),
        "missing_core_fields_before": sorted(missing),
        "proposed_identity_state": proposed_identity.get("identity_state"),
        "proposed_identity_pins": pins,
        "sidecar_path": sidecar_path.relative_to(workspace).as_posix(),
        "sidecar": sidecar,
        "source_manifest_modified": False,
        "catalog_modified": False,
        "provider_requests_performed": False,
        "training_performed": False,
    }


def execute_source_identity_reconciliation(
    archive_id: str, *, root: Path | str | None = None,
    source_root: Path | str | None = None,
) -> dict[str, Any]:
    """Write a hash-bound identity sidecar; source manifest/catalog remain untouched."""
    workspace = _workspace_root(root)
    plan = plan_source_identity_reconciliation(
        archive_id, root=workspace, source_root=source_root,
    )
    if plan["status"] == "already_reconciled":
        return plan
    sidecar_root = _source_identity_reconciliation_root(workspace)
    sidecar_root.mkdir(parents=True, exist_ok=True)
    sidecar_root = _source_identity_reconciliation_root(workspace)
    if sidecar_root.is_symlink() or not sidecar_root.resolve().is_relative_to(workspace):
        raise CatalogError("source_identity_reconciliation_root_invalid")
    sidecar_path = sidecar_root / f"{plan['archive_id']}.json"
    if sidecar_path.exists() or sidecar_path.is_symlink():
        raise CatalogError("source_identity_reconciliation_already_exists")
    temporary_path = sidecar_root / f".{plan['archive_id']}.tmp_{uuid.uuid4().hex}"
    body = (json.dumps(plan["sidecar"], ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
    if len(body) > MAX_IDENTITY_RECONCILIATION_BYTES:
        raise CatalogError("source_identity_reconciliation_too_large")
    try:
        with temporary_path.open("xb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        if sidecar_path.exists() or sidecar_path.is_symlink():
            raise CatalogError("source_identity_reconciliation_already_exists")
        os.rename(temporary_path, sidecar_path)
    except Exception:
        if temporary_path.exists() and not temporary_path.is_symlink():
            temporary_path.unlink()
        raise

    source_path = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    try:
        record = _read_source_record(workspace, source_path, plan["archive_id"])
        if (record["status"] != "failed"
                or record["capture_identity"].get("identity_state") != "legacy_core"
                or record["manifest_sha256"] != plan["source_manifest_sha256"]):
            raise CatalogError("source_identity_reconciliation_post_write_check_failed")
    except Exception:
        if sidecar_path.is_file() and hashlib.sha256(sidecar_path.read_bytes()).digest() == hashlib.sha256(body).digest():
            sidecar_path.unlink()
        raise
    return {
        "status": "executed",
        "archive_id": plan["archive_id"],
        "source_status": record["status"],
        "identity_state": record["capture_identity"].get("identity_state"),
        "manifest_sha256": record["manifest_sha256"],
        "sidecar_path": sidecar_path.relative_to(workspace).as_posix(),
        "sidecar_sha256": hashlib.sha256(body).hexdigest(),
        "source_manifest_modified": False,
        "catalog_modified": False,
        "provider_requests_performed": False,
        "training_performed": False,
    }


def plan_backfill(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
    source_root: Path | str | None = None, viirs_root: Path | str | None = None,
) -> dict[str, Any]:
    """Read existing archive trees and return a no-write backfill plan."""
    workspace = _workspace_root(root)
    # Resolve the intended DB path now so an unsafe path is reported in dry-run
    # too. This does not open or create it.
    resolved_db = resolve_database_path(root=workspace, db_path=db_path)
    sources_root = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    snapshots_root = _archive_root(
        workspace, viirs_root, "data/wildfire_refresh/operational_viirs_swaths", "viirs_root"
    )
    source_records, source_issues, source_scanned = _scan_root(
        workspace, sources_root, snapshot=False
    )
    source_by_id = {row["archive_id"]: row for row in source_records}
    snapshot_records, snapshot_issues, snapshot_scanned = _scan_root(
        workspace, snapshots_root, snapshot=True, source_records=source_by_id
    )
    return {
        "status": "dry_run",
        "database_path": str(resolved_db),
        "sources": {
            "scanned": source_scanned, "valid": len(source_records),
            "invalid": len(source_issues), "records": source_records, "issues": source_issues,
        },
        "snapshots": {
            "scanned": snapshot_scanned, "valid": len(snapshot_records),
            "invalid": len(snapshot_issues), "records": snapshot_records,
            "issues": snapshot_issues,
        },
    }


def _apply_records(
    connection: sqlite3.Connection, plan: dict[str, Any], *,
    workspace: Path, source_root: Path, viirs_root: Path,
) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    connection.execute("BEGIN IMMEDIATE")
    source_records: dict[str, dict[str, Any]] = {}
    source_counts = {key: 0 for key in ("inserted", "updated", "unchanged")}
    for planned in plan["sources"]["records"]:
        current = _read_source_record(workspace, source_root, planned["archive_id"])
        if current != planned:
            raise CatalogError("source_manifest_changed_during_backfill")
        source_records[current["archive_id"]] = current
        source_counts[_upsert_source(connection, current)] += 1
    counts["sources"] = source_counts

    snapshot_counts = {key: 0 for key in ("inserted", "updated", "unchanged")}
    for planned in plan["snapshots"]["records"]:
        current = _read_snapshot_record(
            workspace, viirs_root, planned["run_id"], source_records
        )
        if current != planned:
            raise CatalogError("snapshot_manifest_changed_during_backfill")
        snapshot_counts[_upsert_snapshot(connection, current)] += 1
    counts["snapshots"] = snapshot_counts

    catalog_source_ids = {
        row[0] for row in connection.execute(
            "SELECT archive_id FROM source_archives"
        ).fetchall()
    }
    indexed_source_ids = {
        row[0] for row in connection.execute(
            "SELECT archive_id FROM source_capture_identity_index"
        ).fetchall()
    }
    expected_source_ids = set(source_records)
    incomplete_count = connection.execute(
        "SELECT COUNT(*) FROM source_capture_identity_index "
        "WHERE identity_state='incomplete'"
    ).fetchone()[0]
    if (plan["sources"]["invalid"] or plan["sources"]["scanned"] != len(source_records)
            or catalog_source_ids != expected_source_ids
            or indexed_source_ids != catalog_source_ids or incomplete_count):
        identity_index_state = "blocked"
    else:
        identity_index_state = "ready"
    connection.execute(
        "INSERT INTO catalog_meta(meta_key,meta_value) VALUES (?,?) "
        "ON CONFLICT(meta_key) DO UPDATE SET meta_value=excluded.meta_value",
        (CAPTURE_IDENTITY_INDEX_STATE_KEY, identity_index_state),
    )
    counts["capture_identity_index"] = {identity_index_state: 1}
    connection.commit()
    return counts


def execute_backfill(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
    source_root: Path | str | None = None, viirs_root: Path | str | None = None,
) -> dict[str, Any]:
    """Validate current manifests again, then explicitly upsert the catalog."""
    plan = plan_backfill(
        root=root, db_path=db_path, source_root=source_root, viirs_root=viirs_root
    )
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    sources_root = _archive_root(
        workspace, source_root, "data/wildfire_refresh/operational_sources", "source_root"
    )
    snapshots_root = _archive_root(
        workspace, viirs_root, "data/wildfire_refresh/operational_viirs_swaths", "viirs_root"
    )
    with _write_connection(path) as connection:
        counts = _apply_records(
            connection, plan, workspace=workspace,
            source_root=sources_root, viirs_root=snapshots_root,
        )
    return {
        "status": "executed",
        "database_path": str(path),
        "sources": {
            "scanned": plan["sources"]["scanned"],
            "valid": plan["sources"]["valid"],
            "invalid": plan["sources"]["invalid"],
            **counts["sources"],
        },
        "snapshots": {
            "scanned": plan["snapshots"]["scanned"],
            "valid": plan["snapshots"]["valid"],
            "invalid": plan["snapshots"]["invalid"],
            **counts["snapshots"],
        },
        "capture_identity_index": counts["capture_identity_index"],
        "issues": {
            "sources": plan["sources"]["issues"],
            "snapshots": plan["snapshots"]["issues"],
        },
    }


def _read_saved_cursor(connection: sqlite3.Connection) -> int | None:
    row = connection.execute(
        "SELECT state_value FROM worker_state WHERE state_key='viirs_source_sequence'"
    ).fetchone()
    if row is None:
        return None
    try:
        value = int(row[0])
    except (TypeError, ValueError) as error:
        raise CatalogError("worker_cursor_invalid") from error
    if value < 0:
        raise CatalogError("worker_cursor_invalid")
    return value


def _read_saved_epoch(connection: sqlite3.Connection) -> int | None:
    row = connection.execute(
        "SELECT state_value FROM worker_state WHERE state_key='viirs_source_epoch_max_sequence'"
    ).fetchone()
    if row is None:
        return None
    try:
        value = int(row[0])
    except (TypeError, ValueError) as error:
        raise CatalogError("worker_epoch_invalid") from error
    if value < 0:
        raise CatalogError("worker_epoch_invalid")
    return value


def read_source_page(
    *, page_size: int = 100, cursor: int | None = None,
    epoch_max_sequence: int | None = None,
    now_utc: datetime | str | None = None, root: Path | str | None = None,
    db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Read a bounded source page; never creates or updates the catalog.

    Pages cover all indexed rows, not just currently due rows. A fixed high-water
    mark bounds each sweep while new rows arrive. Due rows are a subset of the
    scanned page. ``cursor_after`` and ``epoch_after`` are proposals; callers
    separately commit both after recording page results.
    """
    if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= MAX_PAGE_SIZE:
        raise CatalogError("page_size_invalid")
    if cursor is not None and (isinstance(cursor, bool) or not isinstance(cursor, int) or cursor < 0):
        raise CatalogError("worker_cursor_invalid")
    if (epoch_max_sequence is not None
            and (isinstance(epoch_max_sequence, bool)
                 or not isinstance(epoch_max_sequence, int) or epoch_max_sequence < 0)):
        raise CatalogError("worker_epoch_invalid")
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    connection = _read_connection(path)
    if connection is None:
        return {
            "status": "catalog_missing", "rows": [], "cursor_before": cursor,
            "due_rows": [], "cursor_after": cursor,
            "epoch_max_sequence": epoch_max_sequence,
            "epoch_after": epoch_max_sequence, "wrapped": False,
            "page_size": page_size,
        }
    try:
        saved_cursor = _read_saved_cursor(connection) if cursor is None else None
        saved_epoch = _read_saved_epoch(connection) if epoch_max_sequence is None else None
        before = cursor if cursor is not None else saved_cursor
        epoch = epoch_max_sequence if epoch_max_sequence is not None else saved_epoch
        maximum = connection.execute(
            "SELECT COALESCE(MAX(sequence),0) FROM source_archives"
        ).fetchone()[0]
        wrapped = False
        if epoch is None:
            epoch = maximum
        if before is None:
            effective_cursor = 0
        elif before >= epoch or not connection.execute(
            "SELECT 1 FROM source_archives WHERE sequence>? AND sequence<=? LIMIT 1",
            (before, epoch),
        ).fetchone():
            # Finish a bounded sweep before starting another. New rows above the
            # prior high-water mark are admitted into the next sweep.
            effective_cursor = 0
            epoch = maximum
            wrapped = True
        else:
            effective_cursor = before
        now = _utc_text(now_utc or datetime.now(UTC), "now_utc")
        columns = (
            "sequence,archive_id,status,manifest_sha256,target_end_utc,created_at_utc,"
            "retry_state,retry_count,next_retry_utc,review_state,review_reason,last_error"
        )
        rows = connection.execute(
            f"SELECT {columns} FROM source_archives WHERE sequence>? AND sequence<=? "
            "ORDER BY sequence LIMIT ?",
            (effective_cursor, epoch, page_size),
        ).fetchall()
        if len(rows) < page_size and effective_cursor > 0:
            wrapped_rows = connection.execute(
                f"SELECT {columns} FROM source_archives WHERE sequence<=? "
                "ORDER BY sequence LIMIT ?",
                (min(effective_cursor, epoch), page_size - len(rows)),
            ).fetchall()
            if wrapped_rows:
                wrapped = True
                rows.extend(wrapped_rows)
        values = [dict(row) for row in rows]
        cursor_after = values[-1]["sequence"] if values else effective_cursor
        due_rows = []
        for row in values:
            target_end = row["target_end_utc"]
            retry_at = row["next_retry_utc"]
            if (row["status"] == "complete" and target_end is not None
                    and target_end <= now
                    and row["retry_state"] in {"pending", "retry_wait"}
                    and (retry_at is None or retry_at <= now)
                    and row["review_state"] in {"none", "resolved"}):
                due_rows.append(row)
        return {
            "status": "ready", "rows": values, "due_rows": due_rows,
            "cursor_before": before, "epoch_max_sequence": epoch,
            "cursor_after": cursor_after, "epoch_after": epoch,
            "wrapped": wrapped,
            "page_size": page_size,
        }
    finally:
        connection.close()


def read_worker_cursor(
    *, root: Path | str | None = None, db_path: Path | str | None = None,
) -> int | None:
    """Read the committed cursor without opening a writable SQLite connection."""
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    connection = _read_connection(path)
    if connection is None:
        return None
    try:
        return _read_saved_cursor(connection)
    finally:
        connection.close()


def read_viirs_snapshots(
    archive_id: str, source_manifest_sha256: str, *,
    root: Path | str | None = None, db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Read indexed VIIRS snapshot metadata in stable insertion order.

    This is only an index lookup. Callers must revalidate each snapshot manifest
    and its artifacts before reuse; a missing catalog remains a no-write result.
    """
    archive_id = _safe_id(archive_id, "archive_id")
    source_hash = _sha256(source_manifest_sha256, "source_manifest_sha256")
    assert source_hash is not None
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    connection = _read_connection(path)
    if connection is None:
        return {
            "status": "catalog_missing", "archive_id": archive_id,
            "source_manifest_sha256": source_hash, "rows": [],
        }
    try:
        rows = connection.execute(
            "SELECT sequence,run_id,archive_id,source_manifest_sha256,status,"
            "manifest_sha256,target_end_utc,created_at_utc,retry_state,retry_count,"
            "next_retry_utc,review_state,review_reason,last_error "
            "FROM viirs_snapshots WHERE archive_id=? AND source_manifest_sha256=? "
            "ORDER BY sequence",
            (archive_id, source_hash),
        ).fetchall()
        return {
            "status": "ready", "archive_id": archive_id,
            "source_manifest_sha256": source_hash,
            "rows": [dict(row) for row in rows],
        }
    finally:
        connection.close()


def commit_worker_cursor(
    cursor: int, *, epoch_max_sequence: int,
    root: Path | str | None = None,
    db_path: Path | str | None = None,
) -> None:
    """Commit a page cursor and its fixed sweep bound after recording results."""
    if isinstance(cursor, bool) or not isinstance(cursor, int) or cursor < 0:
        raise CatalogError("worker_cursor_invalid")
    if (isinstance(epoch_max_sequence, bool) or not isinstance(epoch_max_sequence, int)
            or epoch_max_sequence < 0 or cursor > epoch_max_sequence):
        raise CatalogError("worker_epoch_invalid")
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    if not path.is_file():
        raise CatalogError("catalog_not_initialized")
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            "INSERT INTO worker_state(state_key,state_value) VALUES (?,?) "
            "ON CONFLICT(state_key) DO UPDATE SET state_value=excluded.state_value",
            ("viirs_source_sequence", str(cursor)),
        )
        connection.execute(
            "INSERT INTO worker_state(state_key,state_value) VALUES (?,?) "
            "ON CONFLICT(state_key) DO UPDATE SET state_value=excluded.state_value",
            ("viirs_source_epoch_max_sequence", str(epoch_max_sequence)),
        )
        connection.commit()


def update_retry_state(
    kind: str, entity_id: str, *, retry_state: str,
    retry_count: int | None = None, next_retry_utc: datetime | str | None = None,
    review_state: str | None = None, review_reason: str | None = None,
    last_error: str | None = None, root: Path | str | None = None,
    db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Update catalog retry/review metadata without changing archive manifests."""
    tables = {"source": ("source_archives", "archive_id"),
              "snapshot": ("viirs_snapshots", "run_id")}
    if not isinstance(kind, str) or kind not in tables:
        raise CatalogError("catalog_entity_kind_invalid")
    table, id_column = tables[kind]
    entity_id = _safe_id(entity_id, "archive_id" if kind == "source" else "viirs_run_id")
    if not isinstance(retry_state, str) or retry_state not in RETRY_STATES:
        raise CatalogError("retry_state_invalid")
    if retry_count is not None and (
        isinstance(retry_count, bool) or not isinstance(retry_count, int) or retry_count < 0
    ):
        raise CatalogError("retry_count_invalid")
    next_retry = _utc_text(next_retry_utc, "next_retry_utc", allow_none=True)
    if retry_state == "retry_wait" and next_retry is None:
        raise CatalogError("retry_wait_requires_next_retry_utc")
    if retry_state != "retry_wait" and next_retry is not None:
        raise CatalogError("next_retry_only_allowed_for_retry_wait")
    if review_state is not None and (
        not isinstance(review_state, str) or review_state not in REVIEW_STATES
    ):
        raise CatalogError("review_state_invalid")
    if review_reason is not None and (not isinstance(review_reason, str) or len(review_reason) > 512):
        raise CatalogError("review_reason_invalid")
    if last_error is not None and (not isinstance(last_error, str) or len(last_error) > 512):
        raise CatalogError("last_error_invalid")
    workspace = _workspace_root(root)
    path = resolve_database_path(root=workspace, db_path=db_path)
    if not path.is_file():
        raise CatalogError("catalog_not_initialized")
    with _write_connection(path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            f"SELECT retry_count,review_state,review_reason,last_error FROM {table} "
            f"WHERE {id_column}=?", (entity_id,),
        ).fetchone()
        if existing is None:
            raise CatalogError("catalog_entity_not_found")
        count = existing["retry_count"] if retry_count is None else retry_count
        review = existing["review_state"] if review_state is None else review_state
        reason = existing["review_reason"] if review_reason is None else review_reason
        error = existing["last_error"] if last_error is None else last_error
        connection.execute(
            f"UPDATE {table} SET retry_state=?,retry_count=?,next_retry_utc=?,"
            f"review_state=?,review_reason=?,last_error=? WHERE {id_column}=?",
            (retry_state, count, next_retry, review, reason, error, entity_id),
        )
        connection.commit()
    return {"status": "updated", "kind": kind, "entity_id": entity_id,
            "retry_state": retry_state, "retry_count": count,
            "next_retry_utc": next_retry, "review_state": review}


def _summary(plan: dict[str, Any]) -> dict[str, Any]:
    source_records = plan["sources"].get("records", [])
    identity_state_counts = {"keyed": 0, "legacy_core": 0, "incomplete": 0, "unknown": 0}
    reconciliation_required = []
    if isinstance(source_records, list):
        for record in source_records:
            if not isinstance(record, dict):
                identity_state_counts["unknown"] += 1
                continue
            identity = record.get("capture_identity")
            identity = identity if isinstance(identity, dict) else {}
            state = identity.get("identity_state")
            if state not in {"keyed", "legacy_core", "incomplete"}:
                identity_state_counts["unknown"] += 1
                reconciliation_required.append(record.get("archive_id"))
                continue
            identity_state_counts[state] += 1
            if state == "incomplete":
                reconciliation_required.append(record.get("archive_id"))
    return {
        "status": plan["status"],
        "database_path": plan["database_path"],
        "sources": {key: plan["sources"][key] for key in ("scanned", "valid", "invalid")},
        "capture_identity_review": {
            "manifest_identity_state_counts": identity_state_counts,
            "manual_reconciliation_required_archive_ids": [
                archive_id for archive_id in reconciliation_required
                if isinstance(archive_id, str)
            ],
        },
        "snapshots": {key: plan["snapshots"][key] for key in ("scanned", "valid", "invalid")},
        "issues": {
            "sources": plan["sources"]["issues"][:20],
            "snapshots": plan["snapshots"]["issues"][:20],
        },
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    reconcile = subparsers.add_parser(
        "reconcile-source-identity",
        help="preview verified Gold pins or explicitly write an identity sidecar",
    )
    reconcile.add_argument("archive_id")
    reconcile.add_argument("--root", type=Path,
                           help="workspace root; default is this D: workspace")
    reconcile.add_argument("--source-root", type=Path)
    reconcile.add_argument("--execute", action="store_true",
                           help="write the sidecar; source manifest and SQLite remain unchanged")
    backfill = subparsers.add_parser("backfill", help="plan or explicitly apply archive indexing")
    backfill.add_argument("--root", type=Path,
                          help="workspace root; default is this D: workspace")
    backfill.add_argument("--database", type=Path,
                          help="catalog path, confined beneath the workspace root")
    backfill.add_argument("--source-root", type=Path)
    backfill.add_argument("--viirs-root", type=Path)
    backfill.add_argument("--execute", action="store_true",
                          help="write validated archive rows to SQLite; default is read-only")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "reconcile-source-identity":
            result = (
                execute_source_identity_reconciliation(
                    args.archive_id, root=args.root, source_root=args.source_root,
                )
                if args.execute else plan_source_identity_reconciliation(
                    args.archive_id, root=args.root, source_root=args.source_root,
                )
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
            return 0
        kwargs = {
            "root": args.root, "db_path": args.database,
            "source_root": args.source_root, "viirs_root": args.viirs_root,
        }
        if args.execute:
            result = execute_backfill(**kwargs)
        else:
            result = _summary(plan_backfill(**kwargs))
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
        return 1 if result.get("sources", {}).get("invalid", 0) or result.get("snapshots", {}).get("invalid", 0) else 0
    except Exception as error:
        print(json.dumps({"status": "failed", "error": f"{type(error).__name__}:{str(error)[:160]}"},
                         ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
