"""Shared verification of immutable Gold artifacts referenced by a vintage."""
from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path, PurePosixPath
from typing import Any


SAFE_RUN_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
SHA256_RE = re.compile(r"[0-9a-fA-F]{64}\Z")
MAX_GOLD_MANIFEST_BYTES = 4 * 1024 * 1024


def _confined_existing_path(path: Path, root: Path, field: str) -> Path:
    raw = path if path.is_absolute() else root / path
    try:
        relative = raw.relative_to(root)
    except ValueError as error:
        raise ValueError(f"{field}_path_outside_workspace") from error
    cursor = root
    for part in relative.parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError(f"{field}_symlink_rejected")
    try:
        resolved = raw.resolve(strict=True)
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if resolved == root or not resolved.is_relative_to(root) or not resolved.is_file():
        raise ValueError(f"{field}_path_invalid")
    return resolved


def _relative_manifest_path(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field}_path_invalid")
    normalized = value.strip().replace("\\", "/")
    path = PurePosixPath(normalized)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise ValueError(f"{field}_path_invalid")
    return path.as_posix()


def _sha256_file(path: Path, field: str) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            path_before = path.stat()
            if _stat_signature(opened_before) != _stat_signature(path_before):
                raise ValueError(f"{field}_changed_before_hashing")
            while True:
                block = stream.read(1024 * 1024)
                if not block:
                    break
                digest.update(block)
                size += len(block)
            opened_after = os.fstat(stream.fileno())
        path_after = path.stat()
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if (_stat_signature(opened_before) != _stat_signature(opened_after)
            or _stat_signature(opened_after) != _stat_signature(path_after)
            or path_after.st_size != size):
        raise ValueError(f"{field}_changed_while_hashing")
    return digest.hexdigest(), size


def _stat_signature(stat: os.stat_result) -> tuple[int, int, int, int]:
    return (
        stat.st_dev, stat.st_ino, stat.st_size,
        stat.st_mtime_ns,
    )


def _read_stable_bytes(path: Path, *, max_bytes: int, field: str) -> bytes:
    try:
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            path_before = path.stat()
            if _stat_signature(opened_before) != _stat_signature(path_before):
                raise ValueError(f"{field}_changed_before_read")
            if opened_before.st_size > max_bytes:
                raise ValueError(f"{field}_too_large")
            body = stream.read(max_bytes + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = path.stat()
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if len(body) > max_bytes:
        raise ValueError(f"{field}_too_large")
    if (_stat_signature(opened_before) != _stat_signature(opened_after)
            or _stat_signature(opened_after) != _stat_signature(path_after)
            or path_after.st_size != len(body)):
        raise ValueError(f"{field}_changed_while_reading")
    return body


def gold_reference_pins(
    gold_run_id: str,
    points_path: Path | str,
    points_sha256: str,
    *,
    root: Path | str,
) -> dict[str, str]:
    """Return manifest/grid pins only after verifying the referenced Gold outputs."""
    workspace = Path(root).resolve(strict=True)
    if not workspace.is_dir():
        raise ValueError("workspace_root_invalid")
    if not isinstance(gold_run_id, str) or not SAFE_RUN_ID_RE.fullmatch(gold_run_id):
        raise ValueError("gold_run_id_invalid")
    if not isinstance(points_sha256, str) or not SHA256_RE.fullmatch(points_sha256):
        raise ValueError("weather_reference_sha256_invalid")

    gold_relative = Path("data") / "wildfire_risk" / gold_run_id
    gold_dir = workspace / gold_relative
    manifest_path = _confined_existing_path(
        gold_dir / "manifest.json", workspace, "gold_manifest"
    )
    try:
        manifest_bytes = _read_stable_bytes(
            manifest_path, max_bytes=MAX_GOLD_MANIFEST_BYTES, field="gold_manifest"
        )
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("gold_manifest_unreadable") from error
    if (not isinstance(manifest, dict) or manifest.get("status") != "complete"
            or manifest.get("run_id") != gold_run_id):
        raise ValueError("gold_manifest_not_complete")
    if len(manifest_bytes) > MAX_GOLD_MANIFEST_BYTES:
        raise ValueError("gold_manifest_too_large")

    points_raw = Path(points_path)
    if not points_raw.is_absolute():
        points_raw = workspace / points_raw
    points_file = _confined_existing_path(points_raw, workspace, "weather_reference")
    expected_points_file = _confined_existing_path(
        gold_dir / "silver" / "era5_daily.parquet", workspace,
        "gold_weather_reference",
    )
    if points_file != expected_points_file:
        raise ValueError("weather_reference_path_not_canonical")
    grid_file = _confined_existing_path(
        gold_dir / "gold" / "grid_5000m.parquet", workspace, "gold_grid"
    )
    outputs = manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("gold_manifest_output_inventory_missing")

    def verify_output(path: Path, expected_sha256: str, field: str) -> None:
        expected_name = path.relative_to(workspace).as_posix().casefold()
        matching = []
        for item in outputs:
            if not isinstance(item, dict):
                continue
            try:
                name = _relative_manifest_path(item.get("name"), field).casefold()
            except ValueError:
                continue
            if name == expected_name:
                matching.append(item)
        if len(matching) != 1:
            raise ValueError("gold_manifest_output_inventory_mismatch")
        entry = matching[0]
        actual_hash, actual_size = _sha256_file(path, field)
        expected_size = entry.get("bytes")
        if (entry.get("sha256") != expected_sha256.lower()
                or isinstance(expected_size, bool) or not isinstance(expected_size, int)
                or expected_size != actual_size or actual_hash != expected_sha256.lower()):
            raise ValueError("gold_manifest_output_integrity_mismatch")

    weather_hash = points_sha256.lower()
    verify_output(points_file, weather_hash, "weather_reference")
    grid_hash, _grid_size = _sha256_file(grid_file, "gold_grid")
    verify_output(grid_file, grid_hash, "gold_grid")
    return {
        "gold_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "grid_path": grid_file.relative_to(workspace).as_posix(),
        "grid_sha256": grid_hash,
    }
