"""Stage locally supplied wildfire source files without activating the pipeline.

This command is an offline intake boundary, not a source verifier. It preserves
the supplied bytes and user claims in an isolated staging directory. Staged
files are never promoted to operational archives or marked training-ready.
Both planning and execution check the checkout volume's free space against the
planned copy size plus a reserve; execution repeats the check before writing.
This check is not a reservation against concurrent disk use.
"""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any


ROOT = Path(__file__).resolve().parent
STAGING_ROOT = ROOT / "data" / "wildfire_refresh" / "import_staging"
CHUNK_BYTES = 1024 * 1024
MAX_FILES = 10_000
MAX_FILE_BYTES = 10 * 1024**3
MAX_TOTAL_BYTES = 20 * 1024**3
MIN_FREE_SPACE_RESERVE_BYTES = 1 * 1024**3
MAX_MANIFEST_BYTES = 1 * 1024 * 1024
MAX_DIRECTORY_ENTRIES = 50_000
MAX_DIRECTORIES = 5_000
MAX_DIRECTORY_DEPTH = 32
SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
WINDOWS_RESERVED_NAMES = frozenset(
    {"con", "prn", "aux", "nul"}
    | {f"com{index}" for index in range(1, 10)}
    | {f"lpt{index}" for index in range(1, 10)}
)
SOURCE_KINDS = {
    "weather_forecast",
    "firms_observation",
    "viirs_l2",
    "other",
}
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


class IntakeError(ValueError):
    """Input failed a safety or bounded-scan check."""

    def __init__(
        self, message: str, *, staging_mutation_may_have_occurred: bool = False,
        partial_staging_may_remain: bool = False,
        storage_preflight: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.staging_mutation_may_have_occurred = staging_mutation_may_have_occurred
        self.partial_staging_may_remain = partial_staging_may_remain
        self.storage_preflight = storage_preflight


class IntakeInterrupted(KeyboardInterrupt):
    """Ctrl+C after recording whether staging may have written data."""

    def __init__(self, *, staging_mutation_may_have_occurred: bool,
                 partial_staging_may_remain: bool,
                 staging_published: bool) -> None:
        super().__init__("staging_interrupted")
        self.staging_mutation_may_have_occurred = staging_mutation_may_have_occurred
        self.partial_staging_may_remain = partial_staging_may_remain
        self.staging_published = staging_published


def _has_reparse_point(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError as error:
        raise IntakeError("path_unavailable") from error
    return (stat.S_ISLNK(info.st_mode)
            or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE))


def _workspace_path(raw_path: str) -> Path:
    candidate = Path(raw_path)
    if any(part == ".." for part in candidate.parts):
        raise IntakeError("parent_traversal_rejected")
    if not candidate.is_absolute():
        candidate = ROOT / candidate
    candidate = Path(os.path.abspath(candidate))
    if not candidate.is_relative_to(ROOT):
        raise IntakeError("input_path_outside_d_drive_workspace")

    relative = candidate.relative_to(ROOT)
    current = ROOT
    for part in relative.parts:
        current = current / part
        if _has_reparse_point(current):
            raise IntakeError("reparse_point_rejected")
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as error:
        raise IntakeError("input_path_unavailable") from error
    if (resolved == ROOT or not resolved.is_relative_to(ROOT)
            or not resolved.is_dir()):
        raise IntakeError("input_directory_invalid")

    staging_resolved = STAGING_ROOT.resolve(strict=False)
    if (resolved == staging_resolved
            or resolved.is_relative_to(staging_resolved)
            or staging_resolved.is_relative_to(resolved)):
        raise IntakeError("input_overlaps_staging_root")
    return resolved


def _check_input_path_chain(path: Path, input_root: Path) -> None:
    try:
        relative = path.relative_to(input_root)
    except ValueError as error:
        raise IntakeError("input_file_outside_root") from error
    current = input_root
    for part in relative.parts[:-1]:
        current = current / part
        if _has_reparse_point(current):
            raise IntakeError("input_directory_reparse_point_rejected")
        try:
            resolved = current.resolve(strict=True)
        except OSError as error:
            raise IntakeError("input_directory_changed") from error
        if (not resolved.is_dir() or not resolved.is_relative_to(input_root)):
            raise IntakeError("input_directory_outside_root")


def _scan_files(input_root: Path) -> list[dict[str, Any]]:
    files: list[dict[str, Any]] = []
    total_bytes = 0
    total_entries = 0
    total_directories = 0
    stack = [(input_root, 0)]
    while stack:
        directory, depth = stack.pop()
        try:
            with os.scandir(directory) as scan:
                for entry in scan:
                    total_entries += 1
                    if total_entries > MAX_DIRECTORY_ENTRIES:
                        raise IntakeError("input_directory_entry_limit_exceeded")
                    path = Path(entry.path)
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except OSError as error:
                        raise IntakeError("input_entry_unavailable") from error
                    if (stat.S_ISLNK(info.st_mode)
                            or bool(getattr(info, "st_file_attributes", 0)
                                    & REPARSE_POINT_ATTRIBUTE)):
                        raise IntakeError("reparse_point_rejected")
                    if stat.S_ISDIR(info.st_mode):
                        total_directories += 1
                        if total_directories > MAX_DIRECTORIES:
                            raise IntakeError("input_directory_count_limit_exceeded")
                        if depth >= MAX_DIRECTORY_DEPTH:
                            raise IntakeError("input_directory_depth_limit_exceeded")
                        stack.append((path, depth + 1))
                        continue
                    if not stat.S_ISREG(info.st_mode):
                        raise IntakeError("non_regular_file_rejected")
                    try:
                        relative = path.relative_to(input_root).as_posix()
                    except ValueError as error:
                        raise IntakeError("input_entry_outside_root") from error
                    if info.st_size <= 0:
                        raise IntakeError("empty_input_file_rejected")
                    if info.st_size > MAX_FILE_BYTES:
                        raise IntakeError("input_file_size_limit_exceeded")
                    total_bytes += info.st_size
                    if total_bytes > MAX_TOTAL_BYTES:
                        raise IntakeError("input_total_size_limit_exceeded")
                    files.append({
                        "relative_path": relative,
                        "bytes": info.st_size,
                        "sha256": None,
                    })
                    if len(files) > MAX_FILES:
                        raise IntakeError("input_file_count_limit_exceeded")
        except OSError as error:
            raise IntakeError("input_directory_unreadable") from error
    if not files:
        raise IntakeError("input_directory_empty")
    files.sort(key=lambda item: item["relative_path"])
    return files


def _validate_claim(value: str | None, field: str, *, required: bool = False) -> str | None:
    if value is None:
        if required:
            raise IntakeError(f"{field}_required")
        return None
    cleaned = value.strip()
    if (not cleaned and required) or len(cleaned) > 160 or "\x00" in cleaned:
        raise IntakeError(f"{field}_invalid")
    if "\r" in cleaned or "\n" in cleaned:
        raise IntakeError(f"{field}_invalid")
    return cleaned or None


def _storage_preflight(planned_bytes: int) -> dict[str, Any]:
    if not isinstance(planned_bytes, int) or planned_bytes < 0:
        raise IntakeError("planned_copy_size_invalid")
    try:
        available_bytes = shutil.disk_usage(ROOT).free
    except OSError as error:
        raise IntakeError("staging_volume_space_unavailable") from error
    required_free_bytes = planned_bytes + MIN_FREE_SPACE_RESERVE_BYTES
    return {
        "destination_volume": ROOT.drive,
        "available_bytes": available_bytes,
        "planned_copy_bytes": planned_bytes,
        "minimum_reserve_bytes": MIN_FREE_SPACE_RESERVE_BYTES,
        "required_free_bytes": required_free_bytes,
        "sufficient": available_bytes >= required_free_bytes,
        "check_is_reservation": False,
    }


def create_plan(args: argparse.Namespace) -> dict[str, Any]:
    stage_id = args.stage_id
    if not isinstance(stage_id, str) or not SAFE_ID_RE.fullmatch(stage_id):
        raise IntakeError("stage_id_invalid")
    if args.source_kind not in SOURCE_KINDS:
        raise IntakeError("source_kind_invalid")

    input_root = _workspace_path(args.input_dir)
    files = _scan_files(input_root)
    stage_root = STAGING_ROOT.resolve(strict=False)
    if (stage_root == ROOT or not stage_root.is_relative_to(ROOT)):
        raise IntakeError("staging_root_invalid")
    destination = stage_root / stage_id
    if destination.exists() or destination.is_symlink():
        raise IntakeError("stage_id_already_exists")
    planned_bytes = sum(item["bytes"] for item in files)
    storage_preflight = _storage_preflight(planned_bytes)
    blockers = [
        "staged_files_are_not_canonical_operational_archives",
        "provider_authenticity_and_product_schema_not_verified",
        "label_maturity_and_per_cell_opportunity_not_verified",
    ]
    status = "dry_run"
    if not storage_preflight["sufficient"]:
        status = "blocked"
        blockers.append("insufficient_destination_volume_space")

    return {
        "status": status,
        "stage_id": stage_id,
        "source_kind": args.source_kind,
        "input_directory": input_root.relative_to(ROOT).as_posix(),
        "destination_directory": destination.relative_to(ROOT).as_posix(),
        "files_scanned": len(files),
        "planned_bytes": planned_bytes,
        "storage_preflight": storage_preflight,
        "files": files,
        "source_claims": {
            "provider": _validate_claim(args.provider_claim, "provider_claim", required=True),
            "product": _validate_claim(args.product_claim, "product_claim"),
        },
        "training_ready": False,
        "labels_assigned": False,
        "provider_requests_performed": False,
        "writes_performed": False,
        "blockers": blockers,
    }


def _safe_stage_root() -> tuple[Path, bool]:
    current = ROOT
    created_any = False
    for part in STAGING_ROOT.relative_to(ROOT).parts:
        current = current / part
        try:
            if current.exists() or current.is_symlink():
                if _has_reparse_point(current):
                    raise IntakeError("staging_root_reparse_point_rejected")
                resolved = current.resolve(strict=True)
                if not resolved.is_relative_to(ROOT):
                    raise IntakeError("staging_root_outside_workspace")
            else:
                created_any = True
                current.mkdir()
        except IntakeError as error:
            error.staging_mutation_may_have_occurred |= created_any
            error.partial_staging_may_remain |= created_any
            raise
        except OSError as error:
            raise IntakeError(
                "staging_root_unavailable",
                staging_mutation_may_have_occurred=created_any,
                partial_staging_may_remain=created_any,
            ) from error
        except KeyboardInterrupt:
            raise IntakeInterrupted(
                staging_mutation_may_have_occurred=created_any,
                partial_staging_may_remain=created_any,
                staging_published=False,
            )
    try:
        return STAGING_ROOT.resolve(strict=True), created_any
    except OSError as error:
        raise IntakeError(
            "staging_root_unavailable",
            staging_mutation_may_have_occurred=created_any,
            partial_staging_may_remain=created_any,
        ) from error
    except KeyboardInterrupt:
        raise IntakeInterrupted(
            staging_mutation_may_have_occurred=created_any,
            partial_staging_may_remain=created_any,
            staging_published=False,
        )


def _same_file_state(left: os.stat_result, right: os.stat_result) -> bool:
    return (left.st_size == right.st_size
            and left.st_mtime_ns == right.st_mtime_ns
            and left.st_dev == right.st_dev
            and left.st_ino == right.st_ino)


def _open_source_without_following_reparse_points(source: Path):
    if os.name == "nt":
        import msvcrt
        from ctypes import wintypes

        class _FileTime(ctypes.Structure):
            _fields_ = [
                ("low", wintypes.DWORD),
                ("high", wintypes.DWORD),
            ]

        class _ByHandleFileInformation(ctypes.Structure):
            _fields_ = [
                ("attributes", wintypes.DWORD),
                ("creation_time", _FileTime),
                ("access_time", _FileTime),
                ("write_time", _FileTime),
                ("volume_serial", wintypes.DWORD),
                ("size_high", wintypes.DWORD),
                ("size_low", wintypes.DWORD),
                ("links", wintypes.DWORD),
                ("file_index_high", wintypes.DWORD),
                ("file_index_low", wintypes.DWORD),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
            wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL
        get_info = kernel32.GetFileInformationByHandle
        get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(_ByHandleFileInformation)]
        get_info.restype = wintypes.BOOL

        generic_read = 0x80000000
        share_read_only = 0x00000001
        open_existing = 3
        open_reparse_point = 0x00200000
        sequential_scan = 0x08000000
        handle = create_file(
            str(source), generic_read, share_read_only, None,
            open_existing, open_reparse_point | sequential_scan, None,
        )
        if handle == ctypes.c_void_p(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        owned_by_fd = False
        try:
            info = _ByHandleFileInformation()
            if not get_info(handle, ctypes.byref(info)):
                raise ctypes.WinError(ctypes.get_last_error())
            if info.attributes & REPARSE_POINT_ATTRIBUTE:
                raise IntakeError("input_file_reparse_point_rejected")
            if info.attributes & 0x00000010:  # FILE_ATTRIBUTE_DIRECTORY
                raise IntakeError("input_file_not_regular")
            descriptor = msvcrt.open_osfhandle(
                int(handle), os.O_RDONLY | os.O_BINARY,
            )
            owned_by_fd = True
            return os.fdopen(descriptor, "rb")
        finally:
            if not owned_by_fd:
                close_handle(handle)

    nofollow = getattr(os, "O_NOFOLLOW", None)
    if nofollow is None:
        raise IntakeError("safe_nofollow_file_open_unavailable")
    descriptor = os.open(source, os.O_RDONLY | nofollow)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise IntakeError("input_file_not_regular")
        return os.fdopen(descriptor, "rb")
    except Exception:
        os.close(descriptor)
        raise


def _copy_and_hash(
    source: Path, destination: Path, *, input_root: Path,
    remaining_total_bytes: int,
) -> dict[str, Any]:
    _check_input_path_chain(source, input_root)
    if _has_reparse_point(source):
        raise IntakeError("input_file_reparse_point_rejected")
    resolved_source = source.resolve(strict=True)
    if not resolved_source.is_relative_to(input_root):
        raise IntakeError("input_file_outside_root")
    before = source.stat()
    digest = hashlib.sha256()
    copied = 0
    destination.parent.mkdir(parents=True, exist_ok=True)
    with (_open_source_without_following_reparse_points(source) as source_stream,
          destination.open("xb") as destination_stream):
        opened = os.fstat(source_stream.fileno())
        if not _same_file_state(before, opened):
            raise IntakeError("input_file_changed_before_copy")
        while True:
            chunk = source_stream.read(CHUNK_BYTES)
            if not chunk:
                break
            next_copied = copied + len(chunk)
            if next_copied > MAX_FILE_BYTES:
                raise IntakeError("input_file_size_limit_exceeded")
            if next_copied > remaining_total_bytes:
                raise IntakeError("input_total_size_limit_exceeded")
            copied = next_copied
            digest.update(chunk)
            destination_stream.write(chunk)
        destination_stream.flush()
        os.fsync(destination_stream.fileno())
        after_open = os.fstat(source_stream.fileno())
    _check_input_path_chain(source, input_root)
    if _has_reparse_point(source):
        raise IntakeError("input_file_reparse_point_rejected")
    if source.resolve(strict=True) != resolved_source:
        raise IntakeError("input_file_replaced_during_copy")
    after_path = source.stat()
    if (copied != before.st_size
            or not _same_file_state(before, after_open)
            or not _same_file_state(before, after_path)):
        raise IntakeError("input_file_changed_during_copy")
    return {"bytes": copied, "sha256": digest.hexdigest()}


def execute_plan(args: argparse.Namespace, plan: dict[str, Any]) -> dict[str, Any]:
    storage_preflight = _storage_preflight(plan.get("planned_bytes"))
    if not storage_preflight["sufficient"]:
        raise IntakeError(
            "insufficient_destination_volume_space",
            storage_preflight=storage_preflight,
        )
    mutation_may_have_occurred = False
    partial_staging_may_remain = False
    temporary: Path | None = None
    destination: Path | None = None
    publication_attempted = False
    staged_files: list[dict[str, Any]] = []
    total_copied = 0
    try:
        staging_root, root_created = _safe_stage_root()
        mutation_may_have_occurred = root_created
        stage_id = plan["stage_id"]
        destination = staging_root / stage_id
        if destination.exists() or destination.is_symlink():
            raise IntakeError("stage_id_already_exists")

        input_root = _workspace_path(args.input_dir)
        current_files = _scan_files(input_root)
        expected_inventory = [
            (item["relative_path"], item["bytes"]) for item in plan["files"]
        ]
        current_inventory = [
            (item["relative_path"], item["bytes"]) for item in current_files
        ]
        if current_inventory != expected_inventory:
            raise IntakeError("input_inventory_changed_after_plan")
        temporary = staging_root / f".tmp_{stage_id}_{uuid.uuid4().hex}"
        mutation_may_have_occurred = True
        partial_staging_may_remain = True
        temporary.mkdir()

        planned_total_bytes = plan["planned_bytes"]
        for item in plan["files"]:
            relative = Path(item["relative_path"])
            source = input_root / relative
            target = temporary / "files" / relative
            copied = _copy_and_hash(
                source, target, input_root=input_root,
                remaining_total_bytes=min(
                    MAX_TOTAL_BYTES - total_copied,
                    planned_total_bytes - total_copied,
                ),
            )
            if copied["bytes"] != item["bytes"]:
                raise IntakeError("input_file_size_changed_after_plan")
            total_copied += copied["bytes"]
            staged_files.append({
                "relative_path": relative.as_posix(),
                **copied,
            })

        imported_at = datetime.now(timezone.utc).isoformat()
        manifest = {
            "schema_version": 1,
            "stage_id": stage_id,
            "status": "staged_unverified",
            "source_kind": plan["source_kind"],
            "source_claims": plan["source_claims"],
            "input_directory": plan["input_directory"],
            "imported_at_utc": imported_at,
            "files": staged_files,
            "integrity": {
                "algorithm": "SHA-256",
                "source_and_staged_bytes_match": True,
                "provider_authenticity_verified": False,
                "provider_schema_verified": False,
                "capture_availability_verified": False,
            },
            "labels_assigned": False,
            "maturity_verified": False,
            "per_cell_opportunity_verified": False,
            "training_ready": False,
            "provider_requests_performed": False,
            "filesystem_race_assumption": (
                "Input files, parent directories, and staging workspace must not be "
                "replaced or mutated concurrently while intake runs."
            ),
        }
        manifest_path = temporary / "manifest.json"
        with manifest_path.open("xb") as stream:
            stream.write((json.dumps(
                manifest, ensure_ascii=False, indent=2, sort_keys=True,
            ) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())

        if destination.exists() or destination.is_symlink():
            raise IntakeError("stage_id_already_exists")
        publication_attempted = True
        temporary.rename(destination)
        temporary = None
        partial_staging_may_remain = False
    except BaseException as original_error:
        cleanup_failed = False
        if (temporary is not None and temporary.exists()
                and not temporary.is_symlink()):
            try:
                resolved_temporary = temporary.resolve(strict=False)
                staging_root = STAGING_ROOT.resolve(strict=True)
                if resolved_temporary.parent == staging_root:
                    shutil.rmtree(temporary)
                else:
                    cleanup_failed = True
            except OSError:
                cleanup_failed = True
        elif temporary is not None and (temporary.exists() or temporary.is_symlink()):
            cleanup_failed = True

        partial_staging_may_remain |= cleanup_failed
        staging_published = bool(
            publication_attempted and destination is not None
            and destination.exists()
            and (temporary is None or not temporary.exists())
        )
        if staging_published:
            partial_staging_may_remain = False
        if isinstance(original_error, IntakeError):
            original_error.staging_mutation_may_have_occurred |= mutation_may_have_occurred
            original_error.partial_staging_may_remain |= partial_staging_may_remain
            raise
        if isinstance(original_error, KeyboardInterrupt):
            raise IntakeInterrupted(
                staging_mutation_may_have_occurred=(
                    mutation_may_have_occurred or staging_published
                ),
                partial_staging_may_remain=partial_staging_may_remain,
                staging_published=staging_published,
            ) from original_error
        raise IntakeError(
            "staging_execution_failed",
            staging_mutation_may_have_occurred=(
                mutation_may_have_occurred or staging_published
            ),
            partial_staging_may_remain=partial_staging_may_remain,
        ) from original_error

    return {
        "status": "staged_unverified",
        "stage_id": stage_id,
        "manifest_path": (destination / "manifest.json").relative_to(ROOT).as_posix(),
        "files_staged": len(staged_files),
        "total_bytes_staged": sum(item["bytes"] for item in staged_files),
        "storage_preflight": storage_preflight,
        "training_ready": False,
        "labels_assigned": False,
        "provider_requests_performed": False,
        "writes_performed": True,
        "blockers": [
            blocker for blocker in plan["blockers"]
            if blocker != "insufficient_destination_volume_space"
        ],
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir", required=True,
        help="directory of genuine locally supplied files, inside this D: checkout",
    )
    parser.add_argument("--stage-id", required=True,
                        help="unique ID for the immutable staging directory")
    parser.add_argument("--source-kind", required=True, choices=sorted(SOURCE_KINDS))
    parser.add_argument("--provider-claim", required=True,
                        help="unverified user claim, for example NASA FIRMS")
    parser.add_argument("--product-claim", help="optional unverified product claim")
    parser.add_argument(
        "--execute", action="store_true",
        help="copy and SHA-256 files into import_staging; does not activate the pipeline",
    )
    return parser


def _temporary_stage_state(plan: dict[str, Any] | None) -> bool | None:
    """Check for a bounded, stage-specific temporary directory without following links."""
    stage_id = plan.get("stage_id") if isinstance(plan, dict) else None
    if not isinstance(stage_id, str) or not SAFE_ID_RE.fullmatch(stage_id):
        return None
    current = ROOT
    for part in STAGING_ROOT.relative_to(ROOT).parts:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            return False
        except OSError:
            return None
        if (stat.S_ISLNK(info.st_mode)
                or bool(getattr(info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(info.st_mode)):
            return None
    prefix = f".tmp_{stage_id}_"
    try:
        with os.scandir(STAGING_ROOT) as entries:
            for index, entry in enumerate(entries):
                if index >= MAX_DIRECTORY_ENTRIES:
                    return None
                if not entry.name.startswith(prefix):
                    continue
                temporary_info = entry.stat(follow_symlinks=False)
                if (stat.S_ISLNK(temporary_info.st_mode)
                        or bool(getattr(temporary_info, "st_file_attributes", 0)
                                & REPARSE_POINT_ATTRIBUTE)
                        or not stat.S_ISDIR(temporary_info.st_mode)):
                    return None
                return True
    except FileNotFoundError:
        return False
    except OSError:
        return None
    return False


def _published_stage_state(plan: dict[str, Any] | None) -> bool | None:
    """Read back a fully published stage when interruption lands before result assignment.

    Returns True for a matching published manifest, False when neither the final
    destination nor a temporary stage exists, and None when staging may remain or
    the destination cannot be verified safely.
    """
    if not isinstance(plan, dict):
        return False
    stage_id = plan.get("stage_id")
    destination_value = plan.get("destination_directory")
    if (not isinstance(stage_id, str) or not SAFE_ID_RE.fullmatch(stage_id)
            or not isinstance(destination_value, str)):
        return None
    relative_destination = Path(destination_value)
    if (relative_destination.is_absolute()
            or any(part in {".", ".."} for part in relative_destination.parts)):
        return None
    destination = ROOT / relative_destination
    if (destination != STAGING_ROOT / stage_id
            or not destination.is_relative_to(STAGING_ROOT)):
        return None

    current = ROOT
    for part in relative_destination.parts:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            if current == destination:
                temporary_state = _temporary_stage_state(plan)
                return False if temporary_state is False else None
            return False
        except OSError:
            return None
        if (stat.S_ISLNK(info.st_mode)
                or bool(getattr(info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)):
            return None
    if not stat.S_ISDIR(info.st_mode):
        return None

    manifest_path = destination / "manifest.json"
    try:
        manifest_info = manifest_path.lstat()
        if (stat.S_ISLNK(manifest_info.st_mode)
                or bool(getattr(manifest_info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISREG(manifest_info.st_mode)
                or manifest_info.st_size > 1024 * 1024):
            return None
        _check_input_path_chain(manifest_path, STAGING_ROOT.resolve(strict=True))
        before = manifest_path.stat()
        with _open_source_without_following_reparse_points(manifest_path) as stream:
            opened = os.fstat(stream.fileno())
            if not _same_file_state(before, opened):
                return None
            body = stream.read(1024 * 1024 + 1)
            after_open = os.fstat(stream.fileno())
        _check_input_path_chain(manifest_path, STAGING_ROOT.resolve(strict=True))
        after_path = manifest_path.stat()
        if (len(body) > 1024 * 1024
                or not _same_file_state(before, after_open)
                or not _same_file_state(before, after_path)):
            return None
        manifest = json.loads(body.decode("utf-8"))
    except FileNotFoundError:
        return None
    except (IntakeError, OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(manifest, dict):
        return None

    planned_files = plan.get("files")
    if (not isinstance(planned_files, list)
            or any(not isinstance(item, dict) for item in planned_files)):
        return None
    expected_files = [(item.get("relative_path"), item.get("bytes"))
                      for item in planned_files]
    staged_files = manifest.get("files")
    if (not isinstance(staged_files, list)
            or len(staged_files) != len(expected_files)
            or any(not isinstance(item, dict) for item in staged_files)):
        return None
    actual_files: list[tuple[str, int]] = []
    for item in staged_files:
        relative_path = item.get("relative_path")
        byte_count = item.get("bytes")
        digest = item.get("sha256")
        if (set(item) != {"relative_path", "bytes", "sha256"}
                or not isinstance(relative_path, str)
                or not relative_path
                or "\\" in relative_path
                or Path(relative_path).is_absolute()
                or any(part in {".", ".."} for part in Path(relative_path).parts)
                or Path(relative_path).as_posix() != relative_path
                or not isinstance(byte_count, int)
                or isinstance(byte_count, bool)
                or byte_count <= 0
                or byte_count > MAX_FILE_BYTES
                or not isinstance(digest, str)
                or not re.fullmatch(r"[a-fA-F0-9]{64}", digest)):
            return None
        actual_files.append((relative_path, byte_count))
    if (type(manifest.get("schema_version")) is int
            and manifest.get("schema_version") == 1
            and manifest.get("stage_id") == stage_id
            and manifest.get("status") == "staged_unverified"
            and manifest.get("source_kind") == plan.get("source_kind")
            and manifest.get("input_directory") == plan.get("input_directory")
            and manifest.get("training_ready") is False
            and manifest.get("labels_assigned") is False
            and manifest.get("provider_requests_performed") is False
            and actual_files == expected_files
            and sum(item[1] for item in actual_files
                    if isinstance(item[1], int) and not isinstance(item[1], bool))
            == plan.get("planned_bytes")):
        return True
    return None


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise IntakeError("staged_manifest_duplicate_json_key")
        result[key] = value
    return result


def _existing_staging_root() -> Path | None:
    current = ROOT
    for part in STAGING_ROOT.relative_to(ROOT).parts:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            return None
        except OSError as error:
            raise IntakeError("staging_root_unavailable") from error
        if (stat.S_ISLNK(info.st_mode)
                or bool(getattr(info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(info.st_mode)):
            raise IntakeError("staging_root_unsafe")
    try:
        resolved = current.resolve(strict=True)
    except OSError as error:
        raise IntakeError("staging_root_unavailable") from error
    if resolved != STAGING_ROOT or not resolved.is_relative_to(ROOT):
        raise IntakeError("staging_root_unsafe")
    return resolved


def _read_staged_manifest(stage_dir: Path, staging_root: Path) -> tuple[dict[str, Any], os.stat_result]:
    manifest_path = stage_dir / "manifest.json"
    _check_input_path_chain(manifest_path, staging_root)
    try:
        before = manifest_path.lstat()
    except FileNotFoundError as error:
        raise IntakeError("staged_manifest_missing") from error
    except OSError as error:
        raise IntakeError("staged_manifest_unavailable") from error
    if (stat.S_ISLNK(before.st_mode)
            or bool(getattr(before, "st_file_attributes", 0)
                    & REPARSE_POINT_ATTRIBUTE)):
        raise IntakeError("staged_manifest_unsafe")
    try:
        if (not stat.S_ISREG(before.st_mode)
                or before.st_size > MAX_MANIFEST_BYTES):
            raise IntakeError("staged_manifest_size_or_type_invalid")
        resolved_before = manifest_path.resolve(strict=True)
        if not resolved_before.is_relative_to(stage_dir):
            raise IntakeError("staged_manifest_outside_package")
        content = bytearray()
        with _open_source_without_following_reparse_points(manifest_path) as stream:
            opened = os.fstat(stream.fileno())
            if not _same_file_state(before, opened):
                raise IntakeError("staged_manifest_changed_before_read")
            while True:
                chunk = stream.read(CHUNK_BYTES)
                if not chunk:
                    break
                if len(content) + len(chunk) > MAX_MANIFEST_BYTES:
                    raise IntakeError("staged_manifest_size_limit_exceeded")
                content.extend(chunk)
            after_open = os.fstat(stream.fileno())
        _check_input_path_chain(manifest_path, staging_root)
        if _has_reparse_point(manifest_path):
            raise IntakeError("staged_manifest_unsafe")
        after_path = manifest_path.stat()
        if (len(content) != before.st_size
                or not _same_file_state(before, after_open)
                or not _same_file_state(before, after_path)
                or manifest_path.resolve(strict=True) != resolved_before):
            raise IntakeError("staged_manifest_changed_during_read")
        value = json.loads(
            content.decode("utf-8"), object_pairs_hook=_reject_duplicate_json_keys,
        )
    except IntakeError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise IntakeError("staged_manifest_unreadable_or_malformed") from error
    if not isinstance(value, dict):
        raise IntakeError("staged_manifest_not_object")
    return value, before


def _scan_staged_files(files_root: Path) -> tuple[dict[str, int], set[str]]:
    try:
        files_root_info = files_root.lstat()
    except OSError as error:
        raise IntakeError("staged_files_root_unavailable") from error
    if (stat.S_ISLNK(files_root_info.st_mode)
            or bool(getattr(files_root_info, "st_file_attributes", 0)
                    & REPARSE_POINT_ATTRIBUTE)
            or not stat.S_ISDIR(files_root_info.st_mode)):
        raise IntakeError("staged_files_root_invalid")
    file_sizes: dict[str, int] = {}
    directories: set[str] = set()
    entries_seen = 0
    total_bytes = 0
    stack: list[tuple[Path, int]] = [(files_root, 0)]
    while stack:
        directory, depth = stack.pop()
        try:
            directory_info = directory.lstat()
        except OSError as error:
            raise IntakeError("staged_directory_unavailable") from error
        if (stat.S_ISLNK(directory_info.st_mode)
                or bool(getattr(directory_info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(directory_info.st_mode)):
            raise IntakeError("staged_directory_changed_or_unsafe")
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    entries_seen += 1
                    if entries_seen > MAX_DIRECTORY_ENTRIES:
                        raise IntakeError("staged_entry_limit_exceeded")
                    path = Path(entry.path)
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except OSError as error:
                        raise IntakeError("staged_entry_unavailable") from error
                    if (stat.S_ISLNK(info.st_mode)
                            or bool(getattr(info, "st_file_attributes", 0)
                                    & REPARSE_POINT_ATTRIBUTE)):
                        raise IntakeError("staged_reparse_point_rejected")
                    if stat.S_ISDIR(info.st_mode):
                        relative_dir = path.relative_to(files_root).as_posix()
                        directories.add(relative_dir)
                        if len(directories) > MAX_DIRECTORIES:
                            raise IntakeError("staged_directory_limit_exceeded")
                        if depth >= MAX_DIRECTORY_DEPTH:
                            raise IntakeError("staged_directory_depth_limit_exceeded")
                        stack.append((path, depth + 1))
                        continue
                    if not stat.S_ISREG(info.st_mode):
                        raise IntakeError("staged_non_regular_file_rejected")
                    relative = path.relative_to(files_root).as_posix()
                    if (info.st_size <= 0 or info.st_size > MAX_FILE_BYTES
                            or len(relative) > 1024 or "\\" in relative):
                        raise IntakeError("staged_file_size_or_path_invalid")
                    total_bytes += info.st_size
                    if total_bytes > MAX_TOTAL_BYTES:
                        raise IntakeError("staged_total_size_limit_exceeded")
                    file_sizes[relative] = info.st_size
                    if len(file_sizes) > MAX_FILES:
                        raise IntakeError("staged_file_count_limit_exceeded")
        except IntakeError:
            raise
        except OSError as error:
            raise IntakeError("staged_directory_unreadable") from error
    return file_sizes, directories


def _validate_staged_manifest(manifest: dict[str, Any], stage_id: str) -> tuple[dict[str, int], set[str]]:
    source_kind = manifest.get("source_kind")
    if (type(manifest.get("schema_version")) is not int
            or manifest.get("schema_version") != 1
            or manifest.get("stage_id") != stage_id
            or manifest.get("status") != "staged_unverified"
            or not isinstance(source_kind, str)
            or source_kind not in SOURCE_KINDS
            or not isinstance(manifest.get("source_claims"), dict)):
        raise IntakeError("staged_manifest_identity_or_status_invalid")
    claims = manifest["source_claims"]
    provider_claim = claims.get("provider")
    product_claim = claims.get("product")
    if (set(claims) != {"provider", "product"}
            or not isinstance(provider_claim, str) or not provider_claim
            or len(provider_claim) > 160 or "\x00" in provider_claim
            or "\r" in provider_claim or "\n" in provider_claim
            or (product_claim is not None and (
                not isinstance(product_claim, str) or len(product_claim) > 160
                or "\x00" in product_claim or "\r" in product_claim
                or "\n" in product_claim
            ))):
        raise IntakeError("staged_manifest_source_claims_invalid")
    for field in (
        "labels_assigned", "maturity_verified", "per_cell_opportunity_verified",
        "training_ready", "provider_requests_performed",
    ):
        if manifest.get(field) is not False:
            raise IntakeError("staged_manifest_readiness_flag_invalid")
    integrity = manifest.get("integrity")
    if (not isinstance(integrity, dict)
            or integrity.get("algorithm") != "SHA-256"
            or integrity.get("source_and_staged_bytes_match") is not True
            or any(integrity.get(field) is not False for field in (
                "provider_authenticity_verified", "provider_schema_verified",
                "capture_availability_verified",
            ))):
        raise IntakeError("staged_manifest_integrity_claim_invalid")
    files = manifest.get("files")
    if not isinstance(files, list) or not files or len(files) > MAX_FILES:
        raise IntakeError("staged_manifest_file_list_invalid")
    expected: dict[str, int] = {}
    total_bytes = 0
    folded_names: set[str] = set()
    for item in files:
        if not isinstance(item, dict) or set(item) != {"relative_path", "bytes", "sha256"}:
            raise IntakeError("staged_manifest_file_entry_invalid")
        relative = item.get("relative_path")
        byte_count = item.get("bytes")
        digest = item.get("sha256")
        pure = PurePosixPath(relative) if isinstance(relative, str) else None
        if (pure is None or not relative or len(relative) > 1024
                or pure.is_absolute() or pure.as_posix() != relative
                or any(part in {"", ".", ".."} for part in pure.parts)
                or any(any(character in part for character in ("\\", ":", "\x00"))
                       for part in pure.parts)
                or any(part.endswith((".", " "))
                       or part.rstrip(" .").split(".", 1)[0].casefold()
                       in WINDOWS_RESERVED_NAMES for part in pure.parts)
                or not isinstance(byte_count, int) or isinstance(byte_count, bool)
                or byte_count <= 0 or byte_count > MAX_FILE_BYTES
                or not isinstance(digest, str)
                or not re.fullmatch(r"[a-f0-9]{64}", digest)):
            raise IntakeError("staged_manifest_file_entry_invalid")
        folded = relative.casefold()
        if folded in folded_names:
            raise IntakeError("staged_manifest_duplicate_path")
        folded_names.add(folded)
        expected[relative] = byte_count
        total_bytes += byte_count
        if total_bytes > MAX_TOTAL_BYTES:
            raise IntakeError("staged_manifest_total_size_limit_exceeded")
    expected_directories = {
        parent.as_posix()
        for relative in expected
        for parent in PurePosixPath(relative).parents
        if parent.as_posix() != "."
    }
    return expected, expected_directories


def _hash_staged_file(
    path: Path, files_root: Path, staging_root: Path, expected_bytes: int,
) -> tuple[str, os.stat_result]:
    if not path.is_relative_to(files_root):
        raise IntakeError("staged_file_outside_package")
    _check_input_path_chain(path, staging_root)
    if _has_reparse_point(path):
        raise IntakeError("staged_reparse_point_rejected")
    try:
        before = path.lstat()
        if (stat.S_ISLNK(before.st_mode)
                or bool(getattr(before, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISREG(before.st_mode)):
            raise IntakeError("staged_file_not_regular")
        resolved_before = path.resolve(strict=True)
        if not resolved_before.is_relative_to(files_root):
            raise IntakeError("staged_file_outside_package")
        digest = hashlib.sha256()
        total = 0
        with _open_source_without_following_reparse_points(path) as stream:
            opened = os.fstat(stream.fileno())
            if not _same_file_state(before, opened):
                raise IntakeError("staged_file_changed_before_hash")
            while True:
                chunk = stream.read(CHUNK_BYTES)
                if not chunk:
                    break
                total += len(chunk)
                if total > expected_bytes or total > MAX_FILE_BYTES:
                    raise IntakeError("staged_file_size_changed_during_hash")
                digest.update(chunk)
            after_open = os.fstat(stream.fileno())
        _check_input_path_chain(path, staging_root)
        if _has_reparse_point(path):
            raise IntakeError("staged_reparse_point_rejected")
        after_path = path.lstat()
        if (stat.S_ISLNK(after_path.st_mode)
                or bool(getattr(after_path, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISREG(after_path.st_mode)):
            raise IntakeError("staged_file_changed_during_hash")
        if (total != expected_bytes
                or not _same_file_state(before, after_open)
                or not _same_file_state(before, after_path)
                or path.resolve(strict=True) != resolved_before):
            raise IntakeError("staged_file_changed_during_hash")
        return digest.hexdigest(), after_path
    except IntakeError:
        raise
    except OSError as error:
        raise IntakeError("staged_file_unavailable") from error


def inspect_staged_package(stage_id: str, *, verify_hashes: bool = True) -> dict[str, Any]:
    """Inspect one local stage without changing or promoting it."""
    base = {
        "stage_id": stage_id if isinstance(stage_id, str) else None,
        "lifecycle_status": None,
        "training_ready": False,
        "labels_assigned": False,
        "provider_requests_performed": False,
        "trainer_invoked": False,
        "writes_performed": False,
        "provider_authenticity_verified": False,
        "provider_schema_verified": False,
        "capture_availability_verified": False,
        "maturity_verified": False,
        "per_cell_opportunity_verified": False,
    }
    try:
        if not isinstance(stage_id, str) or not SAFE_ID_RE.fullmatch(stage_id):
            raise IntakeError("stage_id_invalid")
        staging_root = _existing_staging_root()
        if staging_root is None:
            return {
                **base, "status": "not_found", "inspection_status": "unavailable",
                "error": "staging_root_missing",
            }
        staging_root_before = staging_root.lstat()
        if (stat.S_ISLNK(staging_root_before.st_mode)
                or bool(getattr(staging_root_before, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(staging_root_before.st_mode)):
            raise IntakeError("staging_root_unsafe")
        stage_dir = staging_root / stage_id
        try:
            stage_info = stage_dir.lstat()
        except FileNotFoundError:
            return {
                **base, "status": "not_found", "inspection_status": "unavailable",
                "error": "stage_id_not_found",
            }
        if (stat.S_ISLNK(stage_info.st_mode)
                or bool(getattr(stage_info, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(stage_info.st_mode)
                or stage_dir.resolve(strict=True) != stage_dir):
            raise IntakeError("staged_package_directory_unsafe")
        if not stage_dir.resolve(strict=True).is_relative_to(staging_root):
            raise IntakeError("staged_package_outside_root")
        stage_dir_before = stage_info

        try:
            with os.scandir(stage_dir) as entries:
                top_entries: dict[str, int] = {}
                for index, entry in enumerate(entries):
                    if index >= MAX_DIRECTORY_ENTRIES:
                        raise IntakeError("staged_top_level_entry_limit_exceeded")
                    info = entry.stat(follow_symlinks=False)
                    if (stat.S_ISLNK(info.st_mode)
                            or bool(getattr(info, "st_file_attributes", 0)
                                    & REPARSE_POINT_ATTRIBUTE)):
                        raise IntakeError("staged_reparse_point_rejected")
                    top_entries[entry.name] = info.st_mode
        except IntakeError:
            raise
        except OSError as error:
            raise IntakeError("staged_package_unreadable") from error
        if "manifest.json" not in top_entries:
            raise IntakeError("staged_manifest_missing")
        if "files" not in top_entries:
            raise IntakeError("staged_files_root_missing")
        if set(top_entries) != {"manifest.json", "files"}:
            raise IntakeError("staged_package_layout_invalid")
        if not stat.S_ISDIR(top_entries["files"]):
            raise IntakeError("staged_files_root_invalid")

        manifest, manifest_state = _read_staged_manifest(stage_dir, staging_root)
        expected, expected_directories = _validate_staged_manifest(manifest, stage_id)
        files_root = stage_dir / "files"
        before_inventory, before_directories = _scan_staged_files(files_root)
        actual_paths = set(before_inventory)
        expected_paths = set(expected)
        if expected_paths - actual_paths:
            raise IntakeError("staged_file_missing")
        if actual_paths - expected_paths:
            raise IntakeError("staged_file_unlisted")
        if any(before_inventory[path] != expected[path] for path in expected_paths):
            raise IntakeError("staged_file_size_mismatch")
        if before_directories != expected_directories:
            raise IntakeError("staged_directory_inventory_mismatch")

        hashes_checked = 0
        hash_states: dict[str, os.stat_result] = {}
        if verify_hashes:
            expected_hashes = {
                item["relative_path"]: item["sha256"]
                for item in manifest["files"]
            }
            for relative, byte_count in expected.items():
                path = files_root.joinpath(*PurePosixPath(relative).parts)
                actual_hash, file_state = _hash_staged_file(
                    path, files_root, staging_root, byte_count,
                )
                if actual_hash != expected_hashes[relative]:
                    raise IntakeError("staged_file_hash_mismatch")
                hash_states[relative] = file_state
                hashes_checked += 1

        after_inventory, after_directories = _scan_staged_files(files_root)
        manifest_path = stage_dir / "manifest.json"
        _check_input_path_chain(manifest_path, staging_root)
        if _has_reparse_point(manifest_path):
            raise IntakeError("staged_manifest_unsafe")
        manifest_after = manifest_path.lstat()
        stage_dir_after = stage_dir.lstat()
        current_staging_root = _existing_staging_root()
        staging_root_after = staging_root.lstat()
        if (after_inventory != before_inventory
                or after_directories != before_directories
                or not _same_file_state(manifest_state, manifest_after)
                or not stat.S_ISREG(manifest_after.st_mode)
                or not _same_file_state(stage_dir_before, stage_dir_after)
                or stat.S_ISLNK(stage_dir_after.st_mode)
                or bool(getattr(stage_dir_after, "st_file_attributes", 0)
                        & REPARSE_POINT_ATTRIBUTE)
                or not stat.S_ISDIR(stage_dir_after.st_mode)
                or current_staging_root != staging_root
                or not _same_file_state(staging_root_before, staging_root_after)):
            raise IntakeError("staged_package_changed_during_inspection")
        for relative, hashed_state in hash_states.items():
            path = files_root.joinpath(*PurePosixPath(relative).parts)
            _check_input_path_chain(path, staging_root)
            final_state = path.lstat()
            if (stat.S_ISLNK(final_state.st_mode)
                    or bool(getattr(final_state, "st_file_attributes", 0)
                            & REPARSE_POINT_ATTRIBUTE)
                    or not stat.S_ISREG(final_state.st_mode)
                    or not _same_file_state(hashed_state, final_state)):
                raise IntakeError("staged_file_changed_after_hash")

        return {
            **base,
            "status": "inspection_complete",
            "lifecycle_status": manifest["status"],
            "inspection_status": (
                "recorded_bytes_match" if verify_hashes
                else "manifest_and_file_metadata_match"
            ),
            "source_kind": manifest["source_kind"],
            "source_claims": manifest["source_claims"],
            "files_inspected": len(expected),
            "total_bytes": sum(expected.values()),
            "file_hashes_recomputed": verify_hashes,
            "file_hashes_checked": hashes_checked,
            "integrity_scope": (
                "staged bytes match the local staging manifest; provider origin, "
                "product schema, point-in-time availability and labels are not verified"
                if verify_hashes else
                "manifest and file path/size inventory match; content hashes, provider "
                "origin, product schema, point-in-time availability and labels are not verified"
            ),
            "concurrent_mutation_assumption": (
                "staging files and directories are not concurrently replaced or mutated; "
                "the read-only result is not an atomic filesystem snapshot"
            ),
            "blockers": [
                "provider_authenticity_not_verified",
                "provider_schema_not_verified",
                "capture_availability_not_verified",
                "labels_not_assigned",
                "maturity_not_verified",
                "per_cell_opportunity_not_verified",
                "staged_package_not_a_canonical_operational_archive",
            ],
        }
    except IntakeError as error:
        return {
            **base,
            "status": "invalid",
            "inspection_status": "invalid",
            "error": str(error),
        }
    except (OSError, ValueError, TypeError, RecursionError) as error:
        return {
            **base,
            "status": "invalid",
            "inspection_status": "invalid",
            "error": f"staged_package_unavailable:{type(error).__name__}",
        }


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    plan: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    try:
        plan = create_plan(args)
        result = execute_plan(args, plan) if args.execute else plan
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True), flush=True)
        return 1 if result.get("status") == "blocked" else 0
    except KeyboardInterrupt as error:
        completed_result = result if isinstance(result, dict) else {}
        result_status = completed_result.get("status")
        published_state = (
            _published_stage_state(plan)
            if args.execute and result is None else False
        )
        temporary_state = (
            _temporary_stage_state(plan)
            if args.execute else False
        )
        writes_performed = bool(
            completed_result.get("writes_performed", False)
            or getattr(error, "staging_mutation_may_have_occurred", False)
            or published_state is True
            or published_state is None
            or temporary_state is True
            or temporary_state is None
        )
        staging_published = bool(
            getattr(error, "staging_published", False)
            or (result_status == "staged_unverified" and writes_performed)
            or published_state is True
        )
        print(json.dumps({
            "status": "interrupted",
            "result_status": result_status,
            "writes_performed": writes_performed,
            "partial_staging_may_remain": bool(getattr(
                error, "partial_staging_may_remain", False,
            ) or completed_result.get("partial_staging_may_remain", False)
              or published_state is None
              or temporary_state is True
              or temporary_state is None),
            "staging_published": staging_published,
            "provider_requests_performed": False,
            "training_ready": False,
            "storage_preflight": completed_result.get("storage_preflight"),
        }, ensure_ascii=False), flush=True)
        return 130
    except (IntakeError, OSError, ValueError) as error:
        mutation_may_have_occurred = bool(
            getattr(error, "staging_mutation_may_have_occurred", False)
        )
        partial_staging_may_remain = bool(
            getattr(error, "partial_staging_may_remain", False)
        )
        print(json.dumps({
            "status": "blocked",
            "error": f"{type(error).__name__}:{str(error)[:160]}",
            "training_ready": False,
            "provider_requests_performed": False,
            "writes_performed": mutation_may_have_occurred,
            "partial_staging_may_remain": partial_staging_may_remain,
            "storage_preflight": getattr(error, "storage_preflight", None),
        }, ensure_ascii=False), flush=True)
        return 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
