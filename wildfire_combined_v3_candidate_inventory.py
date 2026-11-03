"""Bounded, read-only inventory of immutable v3 candidate bundles.

The inventory rechecks local manifest and Parquet self-consistency and derives
one issue-time group per bundle. It does not prove provider authenticity or
source completeness; those remain the responsibility of the separately pinned
source verifier before an inventory can be treated as trusted evidence.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from pathlib import Path
from typing import Any

import wildfire_prospective_contracts as contracts


ROOT = Path(__file__).resolve().parent
INVENTORY_DOMAIN = b"wildfire-combined-v3-local-candidate-inventory-v1\n"
RESULT_DOMAIN = b"wildfire-combined-v3-candidate-inventory-result-v1\n"
MAX_CANDIDATE_BUNDLES = 2048
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_MANIFEST_BYTES_TOTAL = 64 * 1024 * 1024
MAX_CANDIDATE_ARTIFACT_BYTES = 256 * 1024 * 1024
MAX_CANDIDATE_ARTIFACT_BYTES_TOTAL = 4 * 1024 * 1024 * 1024
MAX_CANDIDATE_ROWS_PER_BUNDLE = 100_000
MAX_CANDIDATE_ROWS_TOTAL = 8_000_000
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
CANDIDATE_ID_RE = re.compile(r"candidate_v3_[0-9a-f]{64}\Z")
ARTIFACT_NAME = "features.parquet"
VERIFIER_ID = "wildfire_combined_v3_local_candidate_inventory_reader"
VERIFIER_CODE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


class CandidateInventoryError(ValueError):
    """Stable failure from the bounded local candidate inventory reader."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _is_reparse(info: os.stat_result) -> bool:
    return (
        stat.S_ISLNK(info.st_mode)
        or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
    )


def _signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns


def _root_path(candidate_root: Path) -> Path:
    try:
        expected = Path(os.path.abspath(
            ROOT / "data" / "wildfire_refresh" / "operational_candidates_v3"
        ))
        candidate_absolute = Path(os.path.abspath(candidate_root))
        if candidate_absolute != expected:
            raise CandidateInventoryError("candidate_inventory_root_invalid")
        current = ROOT
        for part in expected.relative_to(ROOT).parts:
            current = current / part
            info = current.lstat()
            if _is_reparse(info) or not stat.S_ISDIR(info.st_mode):
                raise CandidateInventoryError("candidate_inventory_root_invalid")
        root = candidate_absolute.resolve(strict=True)
    except FileNotFoundError as error:
        raise CandidateInventoryError("candidate_inventory_root_missing") from error
    except CandidateInventoryError:
        raise
    except OSError as error:
        raise CandidateInventoryError("candidate_inventory_root_unreadable") from error
    return root


def _directory_entries(root: Path) -> tuple[os.stat_result, list[tuple[str, tuple[int, int, int, int, int]]]]:
    try:
        root_stat = root.stat()
        items: list[tuple[str, tuple[int, int, int, int, int]]] = []
        with os.scandir(root) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if _is_reparse(info) or not stat.S_ISDIR(info.st_mode):
                    raise CandidateInventoryError("candidate_inventory_unexpected_entry")
                if CANDIDATE_ID_RE.fullmatch(entry.name) is None:
                    raise CandidateInventoryError("candidate_inventory_candidate_id_invalid")
                items.append((entry.name, _signature(info)))
                if len(items) > MAX_CANDIDATE_BUNDLES:
                    raise CandidateInventoryError("candidate_inventory_bundle_limit_exceeded")
    except CandidateInventoryError:
        raise
    except OSError as error:
        raise CandidateInventoryError("candidate_inventory_directory_unreadable") from error
    return root_stat, sorted(items, key=lambda item: item[0])


def _stable_manifest_sha256(path: Path) -> tuple[str, int, bytes]:
    try:
        path_before = path.lstat()
        if _is_reparse(path_before) or not stat.S_ISREG(path_before.st_mode):
            raise CandidateInventoryError("candidate_inventory_manifest_path_invalid")
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if (
                _is_reparse(before)
                or _signature(path_before) != _signature(before)
                or before.st_size > MAX_MANIFEST_BYTES
            ):
                raise CandidateInventoryError("candidate_inventory_manifest_size_invalid")
            raw = stream.read(MAX_MANIFEST_BYTES + 1)
            after = os.fstat(stream.fileno())
        current = path.lstat()
    except CandidateInventoryError:
        raise
    except OSError as error:
        raise CandidateInventoryError("candidate_inventory_manifest_unreadable") from error
    if (
        len(raw) > MAX_MANIFEST_BYTES
        or _signature(before) != _signature(after)
        or _signature(after) != _signature(current)
        or len(raw) != before.st_size
    ):
        raise CandidateInventoryError("candidate_inventory_manifest_changed_or_too_large")
    return hashlib.sha256(raw).hexdigest(), len(raw), raw


def _strict_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _parse_manifest_snapshot(raw: bytes) -> dict[str, Any]:
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_json_object)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
        raise CandidateInventoryError("candidate_inventory_manifest_invalid") from error
    if not isinstance(value, dict):
        raise CandidateInventoryError("candidate_inventory_manifest_invalid")
    return value


def _bundle_snapshot(
    bundle_dir: Path,
) -> tuple[tuple[int, int, int, int, int], tuple[tuple[str, tuple[int, int, int, int, int]], ...]]:
    try:
        directory_info = bundle_dir.lstat()
        if _is_reparse(directory_info) or not stat.S_ISDIR(directory_info.st_mode):
            raise CandidateInventoryError("candidate_inventory_bundle_path_invalid")
        files: list[tuple[str, tuple[int, int, int, int, int]]] = []
        with os.scandir(bundle_dir) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if (
                    entry.name not in {"manifest.json", ARTIFACT_NAME}
                    or _is_reparse(info)
                    or not stat.S_ISREG(info.st_mode)
                ):
                    raise CandidateInventoryError("candidate_inventory_bundle_entry_invalid")
                files.append((entry.name, _signature(info)))
    except CandidateInventoryError:
        raise
    except OSError as error:
        raise CandidateInventoryError("candidate_inventory_bundle_unreadable") from error
    if {name for name, _ in files} != {"manifest.json", ARTIFACT_NAME}:
        raise CandidateInventoryError("candidate_inventory_bundle_files_incomplete")
    return _signature(directory_info), tuple(sorted(files, key=lambda item: item[0]))


def _stable_artifact_sha256(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    try:
        path_before = path.lstat()
        if _is_reparse(path_before) or not stat.S_ISREG(path_before.st_mode):
            raise CandidateInventoryError("candidate_inventory_artifact_path_invalid")
        if path_before.st_size > MAX_CANDIDATE_ARTIFACT_BYTES:
            raise CandidateInventoryError("candidate_inventory_artifact_size_invalid")
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if _signature(path_before) != _signature(before):
                raise CandidateInventoryError("candidate_inventory_artifact_changed_during_read")
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                size += len(chunk)
                if size > MAX_CANDIDATE_ARTIFACT_BYTES:
                    raise CandidateInventoryError("candidate_inventory_artifact_size_invalid")
                digest.update(chunk)
            after = os.fstat(stream.fileno())
        current = path.lstat()
    except CandidateInventoryError:
        raise
    except OSError as error:
        raise CandidateInventoryError("candidate_inventory_artifact_unreadable") from error
    if (
        _signature(before) != _signature(after)
        or _signature(after) != _signature(current)
        or size != before.st_size
    ):
        raise CandidateInventoryError("candidate_inventory_artifact_changed_during_read")
    return digest.hexdigest(), size


def _canonical_utc(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise CandidateInventoryError(f"candidate_inventory_{field}_invalid")
    try:
        from datetime import datetime, timedelta, timezone

        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError) as error:
        raise CandidateInventoryError(f"candidate_inventory_{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0) or parsed.microsecond:
        raise CandidateInventoryError(f"candidate_inventory_{field}_precision_or_timezone_invalid")
    return parsed.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _canonical_json(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, allow_nan=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise CandidateInventoryError("candidate_inventory_result_not_canonical") from error


def _hash(domain: bytes, value: Any) -> str:
    return hashlib.sha256(domain + _canonical_json(value)).hexdigest()


def scan_local_candidate_inventory() -> dict[str, Any]:
    """Scan every direct child bundle under the fixed v3 root; never write.

    A missing root yields a structured blocked result. Any malformed bundle,
    duplicate issue time, unexpected entry, or concurrent directory change
    rejects the whole inventory rather than returning a partial group list.
    """
    try:
        from wildfire_combined_v2_candidates import CANDIDATE_ROOT, read_candidate_bundle

        root = _root_path(CANDIDATE_ROOT)
        root_before, entries_before = _directory_entries(root)
        if not entries_before:
            raise CandidateInventoryError("candidate_inventory_empty")
        groups: list[dict[str, Any]] = []
        total_manifest_bytes = 0
        total_artifact_bytes = 0
        total_candidate_rows = 0
        candidate_manifest_sha256_values: list[str] = []
        candidate_artifact_sha256_values: list[str] = []
        seen_issue_times: set[str] = set()
        seen_source_vintages: set[str] = set()
        for candidate_id, directory_signature in entries_before:
            bundle_dir = root / candidate_id
            bundle_before = _bundle_snapshot(bundle_dir)
            if bundle_before[0] != directory_signature:
                raise CandidateInventoryError("candidate_inventory_bundle_changed_during_scan")
            manifest_path = bundle_dir / "manifest.json"
            manifest_hash_before, manifest_bytes, manifest_raw = _stable_manifest_sha256(
                manifest_path,
            )
            total_manifest_bytes += manifest_bytes
            if total_manifest_bytes > MAX_MANIFEST_BYTES_TOTAL:
                raise CandidateInventoryError("candidate_inventory_manifest_budget_exceeded")
            snapshot_manifest = _parse_manifest_snapshot(manifest_raw)
            snapshot_artifact = snapshot_manifest.get("artifact")
            if not isinstance(snapshot_artifact, dict):
                raise CandidateInventoryError("candidate_inventory_artifact_pin_invalid")
            snapshot_row_count = snapshot_manifest.get("row_count")
            if (
                type(snapshot_row_count) is not int
                or not 0 < snapshot_row_count <= MAX_CANDIDATE_ROWS_PER_BUNDLE
                or total_candidate_rows + snapshot_row_count > MAX_CANDIDATE_ROWS_TOTAL
            ):
                raise CandidateInventoryError("candidate_inventory_row_budget_exceeded")
            snapshot_artifact_bytes = snapshot_artifact.get("bytes")
            snapshot_artifact_sha256 = snapshot_artifact.get("sha256")
            if (
                type(snapshot_artifact_bytes) is not int
                or not 0 < snapshot_artifact_bytes <= MAX_CANDIDATE_ARTIFACT_BYTES
            ):
                raise CandidateInventoryError("candidate_inventory_artifact_size_invalid")
            if not isinstance(snapshot_artifact_sha256, str) or re.fullmatch(
                r"[0-9a-f]{64}", snapshot_artifact_sha256,
            ) is None:
                raise CandidateInventoryError("candidate_inventory_artifact_hash_invalid")
            total_artifact_bytes += snapshot_artifact_bytes
            if total_artifact_bytes > MAX_CANDIDATE_ARTIFACT_BYTES_TOTAL:
                raise CandidateInventoryError("candidate_inventory_artifact_budget_exceeded")
            try:
                frame, manifest = read_candidate_bundle(candidate_id)
            except Exception as error:
                code = getattr(error, "code", None)
                if isinstance(code, str) and re.fullmatch(r"[a-z0-9_]{1,96}", code):
                    raise CandidateInventoryError(f"candidate_bundle_rejected:{code}") from error
                raise CandidateInventoryError(
                    f"candidate_bundle_read_failed:{type(error).__name__}"
                ) from error
            if _canonical_json(snapshot_manifest) != _canonical_json(manifest):
                raise CandidateInventoryError("candidate_inventory_manifest_read_mismatch")
            manifest_hash_after, bytes_after, _ = _stable_manifest_sha256(manifest_path)
            if manifest_hash_before != manifest_hash_after or manifest_bytes != bytes_after:
                raise CandidateInventoryError("candidate_inventory_manifest_changed_during_read")
            artifact_hash_after, artifact_bytes_after = _stable_artifact_sha256(
                bundle_dir / ARTIFACT_NAME,
            )
            if (
                artifact_hash_after != snapshot_artifact_sha256
                or artifact_bytes_after != snapshot_artifact_bytes
            ):
                raise CandidateInventoryError("candidate_inventory_artifact_changed_during_scan")
            bundle_after = _bundle_snapshot(bundle_dir)
            if bundle_before != bundle_after:
                raise CandidateInventoryError("candidate_inventory_bundle_changed_during_scan")

            try:
                issue_time = contracts.canonical_combined_issue_time(
                    manifest.get("issue_time_utc"),
                )
            except ValueError as error:
                raise CandidateInventoryError(
                    f"candidate_inventory_{error}"
                ) from error
            snapshot_id = manifest.get("feature_snapshot_id")
            if not isinstance(snapshot_id, str) or not snapshot_id.strip():
                raise CandidateInventoryError("candidate_inventory_snapshot_id_invalid")
            if issue_time in seen_issue_times:
                raise CandidateInventoryError("candidate_inventory_duplicate_issue_time")
            seen_issue_times.add(issue_time)
            target = manifest.get("target_window")
            if not isinstance(target, dict):
                raise CandidateInventoryError("candidate_inventory_target_window_invalid")
            target_start = _canonical_utc(
                target.get("start_inclusive_utc"), "target_start",
            )
            target_end = _canonical_utc(
                target.get("end_exclusive_utc"), "target_end",
            )
            from datetime import datetime, timedelta

            issue_dt = datetime.fromisoformat(issue_time.replace("Z", "+00:00"))
            start_dt = datetime.fromisoformat(target_start.replace("Z", "+00:00"))
            end_dt = datetime.fromisoformat(target_end.replace("Z", "+00:00"))
            if start_dt != issue_dt or end_dt != issue_dt + timedelta(hours=24):
                raise CandidateInventoryError("candidate_inventory_target_window_mismatch")
            artifact = manifest.get("artifact")
            if not isinstance(artifact, dict):
                raise CandidateInventoryError("candidate_inventory_artifact_pin_invalid")
            artifact_sha256 = artifact.get("sha256")
            if artifact_sha256 != snapshot_artifact_sha256:
                raise CandidateInventoryError("candidate_inventory_artifact_hash_invalid")
            if len(frame) != snapshot_row_count:
                raise CandidateInventoryError("candidate_inventory_manifest_row_count_mismatch")
            total_candidate_rows += len(frame)
            required_columns = {
                "issue_time_utc", "feature_snapshot_id", "source_vintage_id",
                "grid_id", "target_start_utc", "target_end_exclusive_utc",
            }
            if not required_columns.issubset(frame.columns) or frame.empty:
                raise CandidateInventoryError("candidate_inventory_frame_schema_invalid")
            for column, expected in (
                ("issue_time_utc", issue_time),
                ("feature_snapshot_id", snapshot_id),
                ("target_start_utc", target_start),
                ("target_end_exclusive_utc", target_end),
            ):
                actual = {
                    _canonical_utc(value, column)
                    for value in frame[column].tolist()
                }
                if actual != {expected}:
                    raise CandidateInventoryError("candidate_inventory_row_group_mismatch")
            source_vintages = frame["source_vintage_id"]
            if (
                source_vintages.isna().any()
                or not source_vintages.map(
                    lambda value: isinstance(value, str) and bool(value.strip())
                ).all()
                or source_vintages.nunique(dropna=False) != 1
            ):
                raise CandidateInventoryError("candidate_inventory_source_vintage_mismatch")
            source_vintage_id = str(source_vintages.iloc[0])
            if source_vintage_id in seen_source_vintages:
                raise CandidateInventoryError("candidate_inventory_source_vintage_reused")
            seen_source_vintages.add(source_vintage_id)
            grid_ids = frame["grid_id"]
            if (
                grid_ids.isna().any()
                or not grid_ids.map(lambda value: isinstance(value, str) and bool(value.strip())).all()
                or grid_ids.duplicated().any()
            ):
                raise CandidateInventoryError("candidate_inventory_grid_key_invalid")
            groups.append({
                "candidate_id": candidate_id,
                "issue_time_utc": issue_time,
                "feature_snapshot_id": snapshot_id,
                "source_vintage_id": source_vintage_id,
                "target_start_utc": target_start,
                "target_end_exclusive_utc": target_end,
                "candidate_manifest_sha256": manifest_hash_after,
                "candidate_artifact_sha256": artifact_sha256,
                "manifest_bytes": manifest_bytes,
                "artifact_bytes": snapshot_artifact_bytes,
                "row_count": int(len(frame)),
            })
            candidate_manifest_sha256_values.append(manifest_hash_after)
            candidate_artifact_sha256_values.append(artifact_sha256)

        root_after, entries_after = _directory_entries(root)
        if (
            _root_path(CANDIDATE_ROOT) != root
            or _signature(root_before) != _signature(root_after)
            or entries_before != entries_after
        ):
            raise CandidateInventoryError("candidate_inventory_root_changed_during_scan")
        groups.sort(key=lambda item: item["issue_time_utc"])
        inventory_sha256 = _hash(INVENTORY_DOMAIN, groups)
        result: dict[str, Any] = {
            "schema_version": 1,
            "status": "computed",
            "verifier_id": VERIFIER_ID,
            "verifier_code_sha256": VERIFIER_CODE_SHA256,
            "candidate_root": CANDIDATE_ROOT.relative_to(ROOT).as_posix(),
            "candidate_bundle_count": len(groups),
            "candidate_row_count": sum(item["row_count"] for item in groups),
            "candidate_issue_groups": groups,
            "candidate_manifest_sha256_values": sorted(candidate_manifest_sha256_values),
            "candidate_artifact_sha256_values": sorted(candidate_artifact_sha256_values),
            "candidate_issue_inventory_sha256": inventory_sha256,
            "manifest_bytes_read": total_manifest_bytes,
            "candidate_artifact_bytes_verified": total_artifact_bytes,
            "candidate_rows_verified": total_candidate_rows,
            "manifest_authentication": "unsigned_local_self_consistency_only",
            "source_evidence_reverified": False,
            "complete_local_root_scan": True,
            "writes_performed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        }
        result["result_sha256"] = _hash(RESULT_DOMAIN, result)
        return result
    except CandidateInventoryError as error:
        return {
            "schema_version": 1,
            "status": "blocked",
            "verifier_id": VERIFIER_ID,
            "verifier_code_sha256": VERIFIER_CODE_SHA256,
            "blockers": [error.code],
            "candidate_bundle_count": 0,
            "candidate_issue_groups": [],
            "manifest_authentication": "unsigned_local_self_consistency_only",
            "source_evidence_reverified": False,
            "complete_local_root_scan": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        }
    except Exception as error:
        return {
            "schema_version": 1,
            "status": "blocked",
            "verifier_id": VERIFIER_ID,
            "verifier_code_sha256": VERIFIER_CODE_SHA256,
            "blockers": [f"candidate_inventory_unexpected_failure:{type(error).__name__}"],
            "candidate_bundle_count": 0,
            "candidate_issue_groups": [],
            "manifest_authentication": "unsigned_local_self_consistency_only",
            "source_evidence_reverified": False,
            "complete_local_root_scan": False,
            "writes_performed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "training_invoked": False,
            "scoring_invoked": False,
        }
