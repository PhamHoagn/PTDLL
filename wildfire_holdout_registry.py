"""Versioned, append-only registry for prospective held-out cohorts.

The registry is deliberately independent from the rebuildable source/VIIRS
catalog. It stores only rows reserved for final test evaluation and their
source lineage. Call :func:`initialize_registry` explicitly; all other APIs
fail closed when the database is missing or invalid.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from bisect import bisect_right
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence


SCHEMA_VERSION = 1
UTC = timezone.utc
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
GRID_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,199}\Z")
LINEAGE_HASH_FIELDS = (
    "candidate_manifest_sha256",
    "candidate_artifact_sha256",
    "outcome_manifest_sha256",
    "outcome_artifact_set_sha256",
)
ROW_FIELDS = (
    "grid_id", "issue_time_utc", "source_vintage_id",
    "target_start_utc", "target_end_exclusive_utc",
)


class HoldoutRegistryError(RuntimeError):
    """Fail-closed registry result with machine-readable state."""

    def __init__(self, code: str, status: str = "review_required") -> None:
        super().__init__(code)
        self.code = code
        self.status = status


_TABLE_COLUMNS: dict[str, set[str]] = {
    "registry_meta": {"meta_key", "meta_value"},
    "reservations": {
        "generation_id", "training_key", "policy_sha256",
        "label_manifest_sha256", "cohort_sha256", "created_at_utc",
    },
    "heldout_sources": {
        "generation_id", "source_vintage_id", *LINEAGE_HASH_FIELDS,
    },
    "heldout_rows": {
        "generation_id", "grid_id", "issue_time_utc", "source_vintage_id",
        "target_start_utc", "target_end_exclusive_utc",
    },
    "registry_events": {
        "event_sequence", "generation_id", "event_type", "event_at_utc",
        "manifest_relative_path", "manifest_sha256",
    },
}
_REQUIRED_TRIGGERS = {
    f"{table}_{operation.lower()}_forbidden"
    for table in _TABLE_COLUMNS
    for operation in ("UPDATE", "DELETE")
}

_SCHEMA_SQL = """
CREATE TABLE registry_meta (
    meta_key TEXT PRIMARY KEY,
    meta_value TEXT NOT NULL
);
CREATE TABLE reservations (
    generation_id TEXT PRIMARY KEY,
    training_key TEXT NOT NULL UNIQUE,
    policy_sha256 TEXT NOT NULL,
    label_manifest_sha256 TEXT NOT NULL,
    cohort_sha256 TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
CREATE TABLE heldout_sources (
    generation_id TEXT NOT NULL,
    source_vintage_id TEXT NOT NULL,
    candidate_manifest_sha256 TEXT NOT NULL,
    candidate_artifact_sha256 TEXT NOT NULL,
    outcome_manifest_sha256 TEXT NOT NULL,
    outcome_artifact_set_sha256 TEXT NOT NULL,
    PRIMARY KEY (generation_id, source_vintage_id),
    FOREIGN KEY (generation_id) REFERENCES reservations(generation_id)
);
CREATE INDEX ix_heldout_sources_source ON heldout_sources(source_vintage_id);
CREATE INDEX ix_heldout_sources_candidate_manifest
    ON heldout_sources(candidate_manifest_sha256);
CREATE INDEX ix_heldout_sources_candidate_artifact
    ON heldout_sources(candidate_artifact_sha256);
CREATE INDEX ix_heldout_sources_outcome
    ON heldout_sources(outcome_manifest_sha256);
CREATE INDEX ix_heldout_sources_outcome_artifact_set
    ON heldout_sources(outcome_artifact_set_sha256);
CREATE TABLE heldout_rows (
    generation_id TEXT NOT NULL,
    grid_id TEXT NOT NULL,
    issue_time_utc TEXT NOT NULL,
    source_vintage_id TEXT NOT NULL,
    target_start_utc TEXT NOT NULL,
    target_end_exclusive_utc TEXT NOT NULL,
    PRIMARY KEY (
        generation_id, grid_id, issue_time_utc,
        source_vintage_id, target_start_utc, target_end_exclusive_utc
    ),
    FOREIGN KEY (generation_id, source_vintage_id)
        REFERENCES heldout_sources(generation_id, source_vintage_id)
);
CREATE INDEX ix_heldout_rows_window
    ON heldout_rows(target_start_utc, target_end_exclusive_utc);
CREATE TABLE registry_events (
    event_sequence INTEGER PRIMARY KEY,
    generation_id TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('reserved', 'completed')),
    event_at_utc TEXT NOT NULL,
    manifest_relative_path TEXT,
    manifest_sha256 TEXT,
    UNIQUE (generation_id, event_type),
    FOREIGN KEY (generation_id) REFERENCES reservations(generation_id),
    CHECK (
        (event_type = 'reserved' AND manifest_relative_path IS NULL
            AND manifest_sha256 IS NULL)
        OR
        (event_type = 'completed' AND manifest_relative_path IS NOT NULL
            AND manifest_sha256 IS NOT NULL)
    )
);
"""


def _trigger_sql() -> str:
    statements: list[str] = []
    for table in _TABLE_COLUMNS:
        for operation in ("UPDATE", "DELETE"):
            trigger = f"{table}_{operation.lower()}_forbidden"
            statements.append(
                f"CREATE TRIGGER {trigger} BEFORE {operation} ON {table} "
                "BEGIN SELECT RAISE(ABORT, 'holdout_registry_append_only'); END;"
            )
    return "\n".join(statements)


def _normalize_sql(sql: str) -> str:
    return re.sub(r"\s+", "", sql).rstrip(";").casefold()


def _expected_schema_definitions() -> dict[str, str]:
    statements = [part.strip() for part in _SCHEMA_SQL.split(";") if part.strip()]
    expected: dict[str, str] = {}
    for statement in statements:
        match = re.match(
            r"CREATE\s+(?:TABLE|INDEX|TRIGGER)\s+([A-Za-z0-9_]+)",
            statement, flags=re.IGNORECASE,
        )
        if match is None:
            raise RuntimeError("holdout_registry_expected_schema_invalid")
        expected[match.group(1)] = _normalize_sql(statement)
    for table in _TABLE_COLUMNS:
        for operation in ("UPDATE", "DELETE"):
            name = f"{table}_{operation.lower()}_forbidden"
            statement = (
                f"CREATE TRIGGER {name} BEFORE {operation} ON {table} "
                "BEGIN SELECT RAISE(ABORT, 'holdout_registry_append_only'); END;"
            )
            expected[name] = _normalize_sql(statement)
    return expected


def _now_utc() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    byte_count = 0
    try:
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                byte_count += len(chunk)
                digest.update(chunk)
            after = os.fstat(stream.fileno())
        current = path.stat()
    except OSError as error:
        raise HoldoutRegistryError("run_artifact_unavailable") from error
    def signature(info: os.stat_result) -> tuple[int, int, int, int]:
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns

    if (signature(before) != signature(after)
            or signature(after) != signature(current)
            or byte_count != before.st_size):
        raise HoldoutRegistryError("run_artifact_changed_during_verification")
    return byte_count, digest.hexdigest()


def _is_sha256(value: Any) -> bool:
    return isinstance(value, str) and SHA256_RE.fullmatch(value) is not None


def _safe_id(value: Any, field: str, pattern: re.Pattern[str] = ID_RE) -> str:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise HoldoutRegistryError(f"{field}_invalid")
    return value


def _utc(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise HoldoutRegistryError(f"{field}_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise HoldoutRegistryError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise HoldoutRegistryError(f"{field}_must_be_explicit_utc")
    return parsed.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _db_file(db_path: Path | str, *, require_exists: bool) -> Path:
    raw = Path(db_path)
    if raw.is_symlink():
        raise HoldoutRegistryError("registry_symlink_rejected")
    if require_exists and not raw.exists():
        raise HoldoutRegistryError("registry_missing")
    try:
        resolved = raw.resolve(strict=require_exists)
    except OSError as error:
        raise HoldoutRegistryError("registry_path_unavailable") from error
    if require_exists:
        if not resolved.is_file():
            raise HoldoutRegistryError("registry_missing")
    else:
        if resolved.exists():
            raise HoldoutRegistryError("registry_already_exists")
        if not resolved.parent.is_dir():
            raise HoldoutRegistryError("registry_parent_missing")
    return resolved


def _open_existing(db_path: Path | str, *, readonly: bool) -> sqlite3.Connection:
    path = _db_file(db_path, require_exists=True)
    mode = "ro" if readonly else "rw"
    uri = f"{path.as_uri()}?mode={mode}"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=8.0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 8000")
        connection.execute("PRAGMA foreign_keys = ON")
        if not readonly:
            connection.execute("PRAGMA synchronous = FULL")
        _verify_schema(connection)
        return connection
    except HoldoutRegistryError:
        try:
            connection.close()
        except (NameError, UnboundLocalError):
            pass
        raise
    except (sqlite3.Error, OSError, ValueError) as error:
        try:
            connection.close()
        except (NameError, UnboundLocalError):
            pass
        raise HoldoutRegistryError("registry_corrupt_or_unreadable") from error


def _verify_schema(connection: sqlite3.Connection) -> None:
    try:
        check = connection.execute("PRAGMA quick_check").fetchone()
        if check is None or check[0] != "ok":
            raise HoldoutRegistryError("registry_integrity_check_failed")
        actual_tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        }
        if actual_tables != set(_TABLE_COLUMNS):
            raise HoldoutRegistryError("registry_schema_tables_mismatch")
        version = connection.execute(
            "SELECT meta_value FROM registry_meta WHERE meta_key='schema_version'"
        ).fetchone()
        if version is None or version[0] != str(SCHEMA_VERSION):
            raise HoldoutRegistryError("registry_schema_version_unsupported")
        registry_id = connection.execute(
            "SELECT meta_value FROM registry_meta WHERE meta_key='registry_id'"
        ).fetchone()
        if registry_id is None or not isinstance(registry_id[0], str) or not registry_id[0]:
            raise HoldoutRegistryError("registry_identity_missing")
        for table, columns in _TABLE_COLUMNS.items():
            actual_columns = {
                row[1] for row in connection.execute(f"PRAGMA table_info({table})")
            }
            if actual_columns != columns:
                raise HoldoutRegistryError("registry_schema_columns_mismatch")
        actual_definitions = {
            row[0]: _normalize_sql(row[1])
            for row in connection.execute(
                "SELECT name, sql FROM sqlite_master "
                "WHERE type IN ('table', 'index', 'trigger') "
                "AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL"
            )
        }
        expected_definitions = _expected_schema_definitions()
        if actual_definitions != expected_definitions:
            raise HoldoutRegistryError("registry_schema_definition_mismatch")
        if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise HoldoutRegistryError("registry_foreign_key_check_failed")
    except HoldoutRegistryError:
        raise
    except sqlite3.Error as error:
        raise HoldoutRegistryError("registry_corrupt_or_unreadable") from error


def _verify_records(connection: sqlite3.Connection) -> None:
    """Check immutable row digests and reservation event order."""
    reservations = connection.execute(
        "SELECT * FROM reservations ORDER BY generation_id"
    ).fetchall()
    for reservation in reservations:
        generation_id = reservation["generation_id"]
        sources = connection.execute(
            "SELECT source_vintage_id, candidate_manifest_sha256, "
            "candidate_artifact_sha256, outcome_manifest_sha256, "
            "outcome_artifact_set_sha256 "
            "FROM heldout_sources WHERE generation_id=? ORDER BY source_vintage_id",
            (generation_id,),
        ).fetchall()
        rows = connection.execute(
            "SELECT grid_id, issue_time_utc, source_vintage_id, target_start_utc, "
            "target_end_exclusive_utc FROM heldout_rows WHERE generation_id=? "
            "ORDER BY grid_id, issue_time_utc, source_vintage_id, target_start_utc, "
            "target_end_exclusive_utc",
            (generation_id,),
        ).fetchall()
        source_payload = {
            row["source_vintage_id"]: {
                name: row[name] for name in LINEAGE_HASH_FIELDS
            }
            for row in sources
        }
        row_payload = [dict(row) for row in rows]
        payload = {
            "schema": "wildfire-heldout-cohort-v1",
            "rows": row_payload,
            "sources": source_payload,
        }
        digest = _sha256_bytes(json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8"))
        if (not rows or not sources or digest != reservation["cohort_sha256"]):
            raise HoldoutRegistryError("registry_cohort_integrity_failed")
        events = connection.execute(
            "SELECT event_type FROM registry_events WHERE generation_id=? "
            "ORDER BY event_sequence", (generation_id,),
        ).fetchall()
        event_types = [row["event_type"] for row in events]
        if event_types not in (["reserved"], ["reserved", "completed"]):
            raise HoldoutRegistryError("registry_event_history_invalid")
    event_count = connection.execute(
        "SELECT COUNT(*) FROM registry_events"
    ).fetchone()[0]
    if event_count != sum(
        len(connection.execute(
            "SELECT event_type FROM registry_events WHERE generation_id=?",
            (row["generation_id"],),
        ).fetchall()) for row in reservations
    ):
        raise HoldoutRegistryError("registry_orphan_event_detected")


def initialize_registry(db_path: Path | str) -> dict[str, str]:
    """Create a new registry only at an explicit path, never replacing a file.

    The parent directory must already exist. If initialization fails after the
    exclusive file create, the incomplete file is retained for manual review.
    """
    path = _db_file(db_path, require_exists=False)
    flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags, 0o600)
    except FileExistsError as error:
        raise HoldoutRegistryError("registry_already_exists") from error
    except OSError as error:
        raise HoldoutRegistryError("registry_initialization_failed") from error
    os.close(fd)
    registry_id = os.urandom(16).hex()
    try:
        connection = sqlite3.connect(path, timeout=8.0, isolation_level=None)
        try:
            connection.execute("PRAGMA journal_mode = DELETE")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute("PRAGMA foreign_keys = ON")
            connection.executescript(
                "BEGIN EXCLUSIVE;\n"
                + _SCHEMA_SQL
                + _trigger_sql()
                + "\nINSERT INTO registry_meta(meta_key, meta_value) "
                + f"VALUES ('schema_version', '{SCHEMA_VERSION}');\n"
                + "INSERT INTO registry_meta(meta_key, meta_value) "
                + f"VALUES ('registry_id', '{registry_id}');\nCOMMIT;"
            )
            _verify_schema(connection)
        except Exception:
            if connection.in_transaction:
                connection.rollback()
            raise
        finally:
            connection.close()
    except (sqlite3.Error, OSError, HoldoutRegistryError) as error:
        if isinstance(error, HoldoutRegistryError):
            raise
        raise HoldoutRegistryError("registry_initialization_failed") from error
    return {"status": "initialized", "registry_id": registry_id,
            "schema_version": str(SCHEMA_VERSION)}


def verify_registry(db_path: Path | str) -> dict[str, str]:
    """Read-only registry and schema verification; never creates a database."""
    connection = _open_existing(db_path, readonly=True)
    try:
        _verify_records(connection)
        registry_id = connection.execute(
            "SELECT meta_value FROM registry_meta WHERE meta_key='registry_id'"
        ).fetchone()[0]
        return {"status": "valid", "registry_id": registry_id,
                "schema_version": str(SCHEMA_VERSION)}
    finally:
        connection.close()


def _normalize_lineage(source_lineage: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, str]]:
    if not isinstance(source_lineage, Mapping) or not source_lineage:
        raise HoldoutRegistryError("source_lineage_missing")
    normalized: dict[str, dict[str, str]] = {}
    for source_id, record in source_lineage.items():
        source_id = _safe_id(source_id, "source_vintage_id")
        if not isinstance(record, Mapping) or set(record) != set(LINEAGE_HASH_FIELDS):
            raise HoldoutRegistryError("source_lineage_record_invalid")
        hashes = {name: record[name] for name in LINEAGE_HASH_FIELDS}
        if any(not _is_sha256(value) for value in hashes.values()):
            raise HoldoutRegistryError("source_lineage_hash_invalid")
        normalized[source_id] = hashes
    return normalized


def outcome_artifact_set_sha256(
    artifacts: Sequence[Mapping[str, Any]],
) -> str:
    """Hash a canonical outcome artifact inventory's path/role/SHA-256 rows.

    Artifact records may contain other manifest metadata (such as byte counts),
    but only these three pinned fields enter the versioned digest.
    """
    if isinstance(artifacts, (str, bytes)) or not isinstance(artifacts, Sequence) or not artifacts:
        raise HoldoutRegistryError("outcome_artifact_set_empty_or_invalid")
    normalized: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in artifacts:
        if not isinstance(item, Mapping):
            raise HoldoutRegistryError("outcome_artifact_record_invalid")
        path, role, digest = item.get("path"), item.get("role"), item.get("sha256")
        if (not isinstance(path, str) or not path or path.strip() != path
                or "\\" in path or path.startswith("/")
                or any(part in {"", ".", ".."} for part in path.split("/"))):
            raise HoldoutRegistryError("outcome_artifact_path_invalid")
        role = _safe_id(role, "outcome_artifact_role")
        if not _is_sha256(digest):
            raise HoldoutRegistryError("outcome_artifact_hash_invalid")
        identity = (path, role)
        if identity in seen:
            raise HoldoutRegistryError("outcome_artifact_duplicate_identity")
        seen.add(identity)
        normalized.append({"path": path, "role": role, "sha256": digest})
    normalized.sort(key=lambda item: (item["path"], item["role"], item["sha256"]))
    payload = {
        "schema": "wildfire-outcome-artifact-set-v1",
        "artifacts": normalized,
    }
    return _sha256_bytes(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8"))


def _normalize_rows(rows: Sequence[Mapping[str, Any]], field: str) -> list[dict[str, str]]:
    if isinstance(rows, (str, bytes)) or not isinstance(rows, Sequence) or not rows:
        raise HoldoutRegistryError(f"{field}_empty_or_invalid")
    normalized: list[dict[str, str]] = []
    seen: set[tuple[str, ...]] = set()
    for item in rows:
        if not isinstance(item, Mapping) or any(name not in item for name in ROW_FIELDS):
            raise HoldoutRegistryError(f"{field}_row_invalid")
        grid = _safe_id(item["grid_id"], "grid_id", GRID_ID_RE)
        source_id = _safe_id(item["source_vintage_id"], "source_vintage_id")
        issue = _utc(item["issue_time_utc"], "issue_time_utc")
        start = _utc(item["target_start_utc"], "target_start_utc")
        end = _utc(item["target_end_exclusive_utc"], "target_end_exclusive_utc")
        if start != issue:
            raise HoldoutRegistryError("target_start_must_equal_issue_time")
        if start >= end:
            raise HoldoutRegistryError("target_window_invalid")
        start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
        if end_dt - start_dt != timedelta(hours=24):
            raise HoldoutRegistryError("target_window_must_be_24_hours")
        row = {
            "grid_id": grid,
            "issue_time_utc": issue,
            "source_vintage_id": source_id,
            "target_start_utc": start,
            "target_end_exclusive_utc": end,
        }
        key = tuple(row[name] for name in ROW_FIELDS)
        if key in seen:
            raise HoldoutRegistryError(f"{field}_duplicate_row")
        seen.add(key)
        normalized.append(row)
    return sorted(normalized, key=lambda row: tuple(row[name] for name in ROW_FIELDS))


def _cohort_payload(
    test_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, str]], dict[str, dict[str, str]], str]:
    rows = _normalize_rows(test_rows, "test_cohort")
    lineage = _normalize_lineage(source_lineage)
    test_sources = {row["source_vintage_id"] for row in rows}
    if not test_sources <= set(lineage):
        raise HoldoutRegistryError("test_source_lineage_missing")
    sources = {source: lineage[source] for source in sorted(test_sources)}
    payload = {"schema": "wildfire-heldout-cohort-v1", "rows": rows, "sources": sources}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return rows, sources, _sha256_bytes(encoded.encode("utf-8"))


def _validate_current_inputs(
    current_input_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
    test_rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, str]], dict[str, dict[str, str]]]:
    current_rows = _normalize_rows(current_input_rows, "current_input")
    lineage = _normalize_lineage(source_lineage)
    current_sources = {row["source_vintage_id"] for row in current_rows}
    if not current_sources <= set(lineage):
        raise HoldoutRegistryError("current_input_lineage_coverage_missing")
    normalized_tests = _normalize_rows(test_rows, "test_cohort")
    test_keys = {tuple(row[name] for name in ROW_FIELDS) for row in normalized_tests}
    current_keys = {tuple(row[name] for name in ROW_FIELDS) for row in current_rows}
    if not test_keys <= current_keys:
        raise HoldoutRegistryError("test_cohort_not_subset_of_current_inputs")
    return current_rows, lineage


def cohort_sha256(
    test_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
) -> str:
    """Return the deterministic identity digest for a test-only cohort."""
    return _cohort_payload(test_rows, source_lineage)[2]


def _row_tuple(row: Mapping[str, str]) -> tuple[str, ...]:
    return tuple(row[name] for name in ROW_FIELDS)


def _merged_windows(rows: Sequence[Mapping[str, str]]) -> list[tuple[str, str]]:
    """Merge duplicate/overlapping held-out intervals for logarithmic lookup."""
    windows = sorted({
        (row["target_start_utc"], row["target_end_exclusive_utc"])
        for row in rows
    })
    merged: list[list[str]] = []
    for start, end in windows:
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1][1] = end
        else:
            merged.append([start, end])
    return [(start, end) for start, end in merged]


def _window_overlaps(start: str, end: str,
                     windows: Sequence[tuple[str, str]]) -> bool:
    """Check one normalized UTC interval against merged intervals in O(log n)."""
    index = bisect_right(windows, (start, "\uffff")) - 1
    if index >= 0 and windows[index][1] > start:
        return True
    return index + 1 < len(windows) and windows[index + 1][0] < end


def check_test_cohort(
    db_path: Path | str,
    *,
    generation_id: str,
    training_key: str,
    policy_sha256: str,
    label_manifest_sha256: str,
    test_rows: Sequence[Mapping[str, Any]],
    current_input_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
    model_root: Path | str | None = None,
) -> dict[str, Any]:
    """Read-only preflight for generation, source, and temporal holdout reuse.

    This function always opens SQLite with ``mode=ro``. It never initializes a
    missing registry, starts a write transaction, or reserves rows. Conflicts
    are returned as ``review_required`` so a planner can report them directly.
    Missing/corrupt/version-mismatched registry files and invalid inputs raise
    :class:`HoldoutRegistryError` and remain fail-closed.
    """
    generation_id = _safe_id(generation_id, "generation_id")
    if not all(_is_sha256(value) for value in
               (training_key, policy_sha256, label_manifest_sha256)):
        raise HoldoutRegistryError("preflight_hash_invalid")
    normalized_test, test_sources, test_cohort_sha = _cohort_payload(
        test_rows, source_lineage
    )
    current_rows, normalized_lineage = _validate_current_inputs(
        current_input_rows, source_lineage, test_rows
    )

    def conflict(code: str) -> dict[str, Any]:
        return {
            "status": "review_required",
            "blocker": code,
            "generation_id": generation_id,
            "training_key": training_key,
            "cohort_sha256": test_cohort_sha,
            "writes_performed": False,
            "provider_requests_performed": False,
            "trainer_invoked": False,
        }

    connection = _open_existing(db_path, readonly=True)
    try:
        _verify_records(connection)
        existing_generation = _reservation_for_generation(connection, generation_id)
        existing_key = connection.execute(
            "SELECT * FROM reservations WHERE training_key=?", (training_key,)
        ).fetchone()
        if existing_generation is not None:
            if existing_generation["training_key"] != training_key:
                return conflict("generation_id_key_conflict")
            if existing_generation["policy_sha256"] != policy_sha256:
                return conflict("generation_policy_conflict")
            if existing_generation["label_manifest_sha256"] != label_manifest_sha256:
                return conflict("generation_label_bundle_conflict")
            if existing_generation["cohort_sha256"] != test_cohort_sha:
                return conflict("generation_test_cohort_conflict")
            events = connection.execute(
                "SELECT event_type FROM registry_events WHERE generation_id=? "
                "ORDER BY event_sequence", (generation_id,),
            ).fetchall()
            event_types = [row["event_type"] for row in events]
            if event_types == ["reserved"]:
                return conflict("reservation_exists_review_required")
            if event_types != ["reserved", "completed"]:
                return conflict("reservation_event_state_invalid")
            if model_root is None:
                return conflict("completed_manifest_verification_requires_model_root")
            try:
                completion = _verify_completion_manifest(
                    connection, existing_generation, model_root
                )
            except HoldoutRegistryError as error:
                return conflict(error.code)
            return {
                "status": "already_completed",
                "generation_id": generation_id,
                "training_key": training_key,
                "cohort_sha256": test_cohort_sha,
                "manifest_relative_path": completion["manifest_relative_path"],
                "manifest_sha256": completion["manifest_sha256"],
                "writes_performed": False,
                "provider_requests_performed": False,
                "trainer_invoked": False,
            }
        if existing_key is not None:
            return conflict("training_key_generation_conflict")

        old_sources = connection.execute(
            "SELECT source_vintage_id, candidate_manifest_sha256, "
            "candidate_artifact_sha256, outcome_manifest_sha256, "
            "outcome_artifact_set_sha256 FROM heldout_sources"
        ).fetchall()
        old_ids = {row["source_vintage_id"] for row in old_sources}
        old_hashes = {
            row[field] for row in old_sources for field in LINEAGE_HASH_FIELDS
        }
        for source_id, hashes in normalized_lineage.items():
            if source_id in old_ids or old_hashes.intersection(hashes.values()):
                return conflict("heldout_source_or_hash_reuse")

        old_rows = connection.execute(
            "SELECT DISTINCT target_start_utc, target_end_exclusive_utc "
            "FROM heldout_rows"
        ).fetchall()
        old_windows = _merged_windows(old_rows)
        for row in current_rows:
            start, end = row["target_start_utc"], row["target_end_exclusive_utc"]
            if _window_overlaps(start, end, old_windows):
                return conflict("heldout_region_target_window_overlap")
    finally:
        connection.close()

    return {
        "status": "eligible",
        "generation_id": generation_id,
        "training_key": training_key,
        "cohort_sha256": test_cohort_sha,
        "test_row_count": len(normalized_test),
        "test_vintage_count": len(test_sources),
        "writes_performed": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
    }


def reserve_test_cohort(
    db_path: Path | str,
    *,
    generation_id: str,
    training_key: str,
    policy_sha256: str,
    label_manifest_sha256: str,
    test_rows: Sequence[Mapping[str, Any]],
    current_input_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
) -> dict[str, str]:
    """Atomically reserve a test cohort, rejecting prior source/window reuse.

    Only ``test_rows`` and their source lineage are persisted. The full
    ``current_input_rows`` collection is checked against every prior held-out
    source and grid window so an old test row cannot migrate into another split.
    """
    generation_id = _safe_id(generation_id, "generation_id")
    if not all(_is_sha256(value) for value in
               (training_key, policy_sha256, label_manifest_sha256)):
        raise HoldoutRegistryError("reservation_hash_invalid")
    normalized_test_rows, test_sources, test_cohort_sha = _cohort_payload(
        test_rows, source_lineage
    )
    current_rows, normalized_lineage = _validate_current_inputs(
        current_input_rows, source_lineage, test_rows
    )
    connection = _open_existing(db_path, readonly=False)
    try:
        connection.execute("BEGIN IMMEDIATE")
        _verify_schema(connection)
        _verify_records(connection)
        existing = connection.execute(
            "SELECT generation_id, training_key FROM reservations "
            "WHERE generation_id = ? OR training_key = ?",
            (generation_id, training_key),
        ).fetchall()
        if existing:
            if any(row["generation_id"] == generation_id
                   and row["training_key"] != training_key for row in existing):
                raise HoldoutRegistryError("generation_id_key_conflict")
            if any(row["training_key"] == training_key
                   and row["generation_id"] != generation_id for row in existing):
                raise HoldoutRegistryError("training_key_generation_conflict")
            raise HoldoutRegistryError("reservation_exists_review_required")

        old_sources = connection.execute(
            "SELECT source_vintage_id, candidate_manifest_sha256, "
            "candidate_artifact_sha256, outcome_manifest_sha256, "
            "outcome_artifact_set_sha256 FROM heldout_sources"
        ).fetchall()
        old_ids = {row["source_vintage_id"] for row in old_sources}
        old_hashes = {
            row[field] for row in old_sources for field in LINEAGE_HASH_FIELDS
        }
        for source_id, hashes in normalized_lineage.items():
            if source_id in old_ids or old_hashes.intersection(hashes.values()):
                raise HoldoutRegistryError("heldout_source_or_hash_reuse")

        old_rows = connection.execute(
            "SELECT DISTINCT target_start_utc, target_end_exclusive_utc "
            "FROM heldout_rows"
        ).fetchall()
        old_windows = _merged_windows(old_rows)
        for row in current_rows:
            start, end = row["target_start_utc"], row["target_end_exclusive_utc"]
            if _window_overlaps(start, end, old_windows):
                raise HoldoutRegistryError("heldout_region_target_window_overlap")

        connection.execute(
            "INSERT INTO reservations VALUES (?, ?, ?, ?, ?, ?)",
            (generation_id, training_key, policy_sha256, label_manifest_sha256,
             test_cohort_sha, _now_utc()),
        )
        connection.executemany(
            "INSERT INTO heldout_sources VALUES (?, ?, ?, ?, ?, ?)",
            [(generation_id, source_id, source["candidate_manifest_sha256"],
              source["candidate_artifact_sha256"], source["outcome_manifest_sha256"],
              source["outcome_artifact_set_sha256"])
             for source_id, source in test_sources.items()],
        )
        connection.executemany(
            "INSERT INTO heldout_rows VALUES (?, ?, ?, ?, ?, ?)",
            [(generation_id, row["grid_id"], row["issue_time_utc"],
              row["source_vintage_id"], row["target_start_utc"],
              row["target_end_exclusive_utc"]) for row in normalized_test_rows],
        )
        connection.execute(
            "INSERT INTO registry_events "
            "(generation_id, event_type, event_at_utc) VALUES (?, 'reserved', ?)",
            (generation_id, _now_utc()),
        )
        connection.commit()
    except HoldoutRegistryError:
        if connection.in_transaction:
            connection.rollback()
        raise
    except sqlite3.IntegrityError as error:
        if connection.in_transaction:
            connection.rollback()
        raise HoldoutRegistryError("reservation_conflict") from error
    except sqlite3.Error as error:
        if connection.in_transaction:
            connection.rollback()
        raise HoldoutRegistryError("registry_reservation_failed") from error
    finally:
        connection.close()
    return {"status": "reserved", "generation_id": generation_id,
            "training_key": training_key, "cohort_sha256": test_cohort_sha}


def _manifest_record(
    manifest_path: Path | str, model_root: Path | str,
    expected: Mapping[str, str],
) -> tuple[str, str, dict[str, Any]]:
    root_raw = Path(model_root)
    if root_raw.is_symlink():
        raise HoldoutRegistryError("model_root_symlink_rejected")
    try:
        root = root_raw.resolve(strict=True)
        raw = Path(manifest_path)
        if not raw.is_absolute():
            raw = root / raw
        if raw.is_symlink():
            raise HoldoutRegistryError("run_manifest_symlink_rejected")
        lexical = raw.absolute()
        for parent in (lexical, *lexical.parents):
            if parent == root:
                break
            if parent.is_symlink():
                raise HoldoutRegistryError("run_manifest_path_symlink_rejected")
        resolved = raw.resolve(strict=True)
    except OSError as error:
        raise HoldoutRegistryError("run_manifest_unavailable") from error
    if not root.is_dir() or not resolved.is_file() or not resolved.is_relative_to(root):
        raise HoldoutRegistryError("run_manifest_outside_model_root")
    if resolved.name != "manifest.json":
        raise HoldoutRegistryError("run_manifest_filename_invalid")
    relative = resolved.relative_to(root).as_posix()
    try:
        raw_bytes = resolved.read_bytes()
        if len(raw_bytes) > 1024 * 1024:
            raise HoldoutRegistryError("run_manifest_oversize")
        manifest = json.loads(raw_bytes.decode("utf-8"))
    except HoldoutRegistryError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise HoldoutRegistryError("run_manifest_unreadable") from error
    if not isinstance(manifest, dict):
        raise HoldoutRegistryError("run_manifest_invalid")
    required = {
        "status": "complete",
        "training_ready": True,
        "trainer_invoked": True,
        "provider_requests_performed": False,
        "training_key": expected["training_key"],
        "evaluation_generation_id": expected["generation_id"],
        "policy_sha256": expected["policy_sha256"],
        "label_manifest_sha256": expected["label_manifest_sha256"],
        "holdout_cohort_sha256": expected["cohort_sha256"],
    }
    if any(manifest.get(name) != value for name, value in required.items()):
        raise HoldoutRegistryError("run_manifest_reservation_mismatch")
    if manifest.get("model_run_id") != resolved.parent.name:
        raise HoldoutRegistryError("run_manifest_id_mismatch")
    _verify_run_artifacts(resolved.parent, manifest, expected)
    return relative, _sha256_bytes(raw_bytes), manifest


def _verify_run_artifacts(
    run_dir: Path, manifest: Mapping[str, Any], expected: Mapping[str, str],
) -> None:
    """Verify the exact trainer artifact inventory before accepting completion."""
    expected_names = {
        "selection_locked_before_test.json", "heldout_test.parquet",
        "model.joblib", "report.json",
    }
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, dict) or set(artifacts) != expected_names:
        raise HoldoutRegistryError("run_manifest_artifact_inventory_invalid")
    if {path.name for path in run_dir.iterdir()} != expected_names | {"manifest.json"}:
        raise HoldoutRegistryError("run_artifact_directory_inventory_invalid")
    checked_hashes: dict[str, str] = {}
    for name, record in artifacts.items():
        if (not isinstance(record, dict) or set(record) != {"bytes", "sha256"}
                or not isinstance(record.get("bytes"), int)
                or isinstance(record.get("bytes"), bool) or record["bytes"] < 0
                or not _is_sha256(record.get("sha256"))):
            raise HoldoutRegistryError("run_manifest_artifact_record_invalid")
        path = run_dir / name
        if path.is_symlink():
            raise HoldoutRegistryError("run_artifact_symlink_rejected")
        try:
            resolved = path.resolve(strict=True)
        except OSError as error:
            raise HoldoutRegistryError("run_artifact_unavailable") from error
        if not resolved.is_relative_to(run_dir) or not resolved.is_file():
            raise HoldoutRegistryError("run_artifact_path_invalid")
        byte_count, digest = _sha256_file(resolved)
        if byte_count != record["bytes"] or digest != record["sha256"]:
            raise HoldoutRegistryError("run_artifact_hash_mismatch")
        checked_hashes[name] = digest
    if manifest.get("selection_lock_sha256") != checked_hashes[
            "selection_locked_before_test.json"]:
        raise HoldoutRegistryError("run_selection_lock_hash_mismatch")
    identity = {
        "training_key": expected["training_key"],
        "evaluation_generation_id": expected["generation_id"],
        "holdout_cohort_sha256": expected["cohort_sha256"],
        "policy_sha256": expected["policy_sha256"],
    }
    for name in ("selection_locked_before_test.json", "report.json"):
        try:
            record = json.loads((run_dir / name).read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise HoldoutRegistryError("run_identity_artifact_unreadable") from error
        if not isinstance(record, dict) or any(
                record.get(field) != value for field, value in identity.items()):
            raise HoldoutRegistryError("run_identity_artifact_mismatch")
    try:
        lock = json.loads((run_dir / "selection_locked_before_test.json").read_text(
            encoding="utf-8"
        ))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise HoldoutRegistryError("run_selection_lock_unreadable") from error
    if lock.get("written_before_test_scoring") is not True:
        raise HoldoutRegistryError("run_selection_lock_not_pretest")


def _reservation_for_generation(
    connection: sqlite3.Connection, generation_id: str,
) -> sqlite3.Row | None:
    return connection.execute(
        "SELECT * FROM reservations WHERE generation_id = ?", (generation_id,)
    ).fetchone()


def _verify_completion_manifest(
    connection: sqlite3.Connection,
    reservation: sqlite3.Row,
    model_root: Path | str,
) -> dict[str, Any]:
    events = connection.execute(
        "SELECT * FROM registry_events WHERE generation_id=? ORDER BY event_sequence",
        (reservation["generation_id"],),
    ).fetchall()
    if len(events) != 2 or [event["event_type"] for event in events] != [
        "reserved", "completed"
    ]:
        raise HoldoutRegistryError("reservation_not_completed_review_required")
    complete_event = events[1]
    if not _is_sha256(complete_event["manifest_sha256"]):
        raise HoldoutRegistryError("completion_manifest_hash_missing")
    root_raw = Path(model_root)
    if root_raw.is_symlink():
        raise HoldoutRegistryError("model_root_symlink_rejected")
    root = root_raw.resolve(strict=True)
    relative = Path(complete_event["manifest_relative_path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise HoldoutRegistryError("completion_manifest_path_invalid")
    manifest_path = root / relative
    actual_relative, digest, manifest = _manifest_record(
        manifest_path, root,
        {
            "generation_id": reservation["generation_id"],
            "training_key": reservation["training_key"],
            "policy_sha256": reservation["policy_sha256"],
            "label_manifest_sha256": reservation["label_manifest_sha256"],
            "cohort_sha256": reservation["cohort_sha256"],
        },
    )
    if actual_relative != complete_event["manifest_relative_path"]:
        raise HoldoutRegistryError("completion_manifest_path_mismatch")
    if digest != complete_event["manifest_sha256"]:
        raise HoldoutRegistryError("completion_manifest_hash_mismatch")
    return {"manifest_relative_path": actual_relative,
            "manifest_sha256": digest, "manifest": manifest}


def complete_reservation(
    db_path: Path | str,
    *,
    generation_id: str,
    training_key: str,
    manifest_path: Path | str,
    model_root: Path | str,
    include_write_status: bool = False,
) -> dict[str, Any]:
    """Append completion only after validating the published final manifest."""
    generation_id = _safe_id(generation_id, "generation_id")
    if not _is_sha256(training_key):
        raise HoldoutRegistryError("training_key_invalid")
    connection = _open_existing(db_path, readonly=False)
    try:
        connection.execute("BEGIN IMMEDIATE")
        _verify_schema(connection)
        _verify_records(connection)
        reservation = _reservation_for_generation(connection, generation_id)
        if reservation is None or reservation["training_key"] != training_key:
            raise HoldoutRegistryError("reservation_not_found_or_key_mismatch")
        expected = {
            "generation_id": generation_id,
            "training_key": training_key,
            "policy_sha256": reservation["policy_sha256"],
            "label_manifest_sha256": reservation["label_manifest_sha256"],
            "cohort_sha256": reservation["cohort_sha256"],
        }
        relative, manifest_sha, _ = _manifest_record(manifest_path, model_root, expected)
        existing = connection.execute(
            "SELECT * FROM registry_events WHERE generation_id=? AND event_type='completed'",
            (generation_id,),
        ).fetchone()
        if existing is not None:
            if (existing["manifest_relative_path"] == relative
                    and existing["manifest_sha256"] == manifest_sha):
                connection.commit()
                result: dict[str, Any] = {
                    "status": "complete", "generation_id": generation_id,
                    "manifest_sha256": manifest_sha,
                }
                if include_write_status:
                    result["writes_performed"] = False
                return result
            raise HoldoutRegistryError("completion_conflict_review_required")
        connection.execute(
            "INSERT INTO registry_events "
            "(generation_id, event_type, event_at_utc, manifest_relative_path, manifest_sha256) "
            "VALUES (?, 'completed', ?, ?, ?)",
            (generation_id, _now_utc(), relative, manifest_sha),
        )
        connection.commit()
    except HoldoutRegistryError:
        if connection.in_transaction:
            connection.rollback()
        raise
    except sqlite3.Error as error:
        if connection.in_transaction:
            connection.rollback()
        raise HoldoutRegistryError("registry_completion_failed") from error
    finally:
        connection.close()
    result = {"status": "complete", "generation_id": generation_id,
              "manifest_sha256": manifest_sha}
    if include_write_status:
        result["writes_performed"] = True
    return result


def lookup_completed(
    db_path: Path | str,
    *,
    generation_id: str,
    training_key: str,
    policy_sha256: str,
    label_manifest_sha256: str,
    test_rows: Sequence[Mapping[str, Any]],
    source_lineage: Mapping[str, Mapping[str, Any]],
    model_root: Path | str,
) -> dict[str, str] | None:
    """Read-only exact-completed lookup with final-manifest revalidation.

    Returns ``None`` only when this generation is absent. An incomplete,
    reserved, colliding, or integrity-failing record raises a review error.
    """
    generation_id = _safe_id(generation_id, "generation_id")
    if not all(_is_sha256(value) for value in
               (training_key, policy_sha256, label_manifest_sha256)):
        raise HoldoutRegistryError("lookup_hash_invalid")
    _, _, test_cohort_sha = _cohort_payload(test_rows, source_lineage)
    connection = _open_existing(db_path, readonly=True)
    try:
        _verify_records(connection)
        reservation = _reservation_for_generation(connection, generation_id)
        if reservation is None:
            return None
        expected = {
            "training_key": training_key,
            "policy_sha256": policy_sha256,
            "label_manifest_sha256": label_manifest_sha256,
            "cohort_sha256": test_cohort_sha,
        }
        if any(reservation[field] != value for field, value in expected.items()):
            raise HoldoutRegistryError("completed_lookup_identity_conflict")
        completion = _verify_completion_manifest(connection, reservation, model_root)
        return {
            "status": "already_completed",
            "generation_id": generation_id,
            "training_key": training_key,
            "cohort_sha256": test_cohort_sha,
            "manifest_relative_path": completion["manifest_relative_path"],
            "manifest_sha256": completion["manifest_sha256"],
        }
    finally:
        connection.close()


def main(argv: list[str] | None = None) -> int:
    """Expose explicit D-workspace registry administration commands."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("initialize-empty", "verify"))
    args = parser.parse_args(argv)
    path = (Path(__file__).resolve().parent / "data" / "wildfire_risk_models"
            / "operational_holdout_registry.sqlite3")
    try:
        result = (initialize_registry(path) if args.command == "initialize-empty"
                  else verify_registry(path))
    except HoldoutRegistryError as error:
        print(json.dumps({"status": error.status, "blocker": error.code,
                          "registry_path": str(path)}, sort_keys=True))
        return 2
    print(json.dumps({**result, "registry_path": str(path)}, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
