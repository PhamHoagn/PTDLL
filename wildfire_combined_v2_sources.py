"""Read-only integrity/as-of preflight for combined-v2 component bundles.

This module verifies local manifests and artifact bytes, then performs bounded
Gold, forecast, historical-weather, and fire-history row scans. Row-derived
coverage facts do not promote self-attested completeness or availability claims.
Trusted as-of evidence, a compatible forecast producer, and full-region
fire-snapshot completeness remain separate gates before inputs can enter the
transformer.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Any

import wildfire_prospective_contracts as contracts


ROOT = Path(__file__).resolve().parent
DATA_ROOT = ROOT / "data"
WILDFIRE_ROOT = DATA_ROOT / "wildfire_risk"
REFRESH_ROOT = DATA_ROOT / "wildfire_refresh"
FORECAST_ROOT = REFRESH_ROOT / "operational_sources"
WEATHER_HISTORY_ROOT = REFRESH_ROOT / "operational_weather_history"
FIRE_HISTORY_ROOT = REFRESH_ROOT / "operational_fire_history"

SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\Z")
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_ARTIFACT_BYTES = 2 * 1024 * 1024 * 1024
MAX_TOTAL_ARTIFACT_BYTES = 4 * 1024 * 1024 * 1024
MAX_ARTIFACTS = 64
MAX_PARQUET_ROWS = 20_000_000
MAX_GOLD_GRID_ROWS = 100_000
# Source row scans have stricter caps than metadata-only Parquet inspection.
# Hour bitmasks bound hourly-key state; fire ID uniqueness is capped separately.
MAX_BUNDLE_ROW_SCAN_ROWS = 1_000_000
MAX_FIRE_ROW_SCAN_ROWS = 250_000
ROW_SCAN_BATCH_SIZE = 8_192
REPARSE_POINT_ATTRIBUTE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
GOLD_GRID_CRS = "EPSG:6933"
WEATHER_VALUE_COLUMNS = (
    "temperature_2m_c", "relative_humidity_2m_pct",
    "precipitation_mm", "wind_speed_10m_ms",
)

GOLD_GRID_COLUMNS = {
    "grid_id", "grid_version", "weather_grid_id", "ix", "iy",
    "grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m", "forest_fraction",
    "elevation_center_m", "slope_estimate_deg", "center_lat", "center_lon",
    "forest_valid_pixels", "forest_treecover_pixels", "forest_coverage_status",
}
FORECAST_COLUMNS = {
    "weather_grid_id", "issue_time_utc", "valid_time_utc",
    "source_available_at_utc", "retrieved_at_utc", "available_at_utc",
    "availability_method",
    "temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm",
    "wind_speed_10m_ms",
}
HISTORICAL_WEATHER_COLUMNS = {
    "weather_grid_id", "valid_time_utc", "source_available_at_utc",
    "retrieved_at_utc", "available_at_utc", "availability_method",
    "temperature_2m_c", "relative_humidity_2m_pct", "precipitation_mm",
    "wind_speed_10m_ms",
}
FIRE_HISTORY_COLUMNS = {
    "detection_id", "grid_id", "latitude", "longitude", "event_time_utc",
    "source_available_at_utc", "retrieved_at_utc", "available_at_utc",
    "availability_method",
}
ALLOWED_AVAILABILITY_METHODS = {
    "verified_provider_publication",
    "contemporaneous_capture_with_attested_utc_clock",
}


class _SourceVerificationError(ValueError):
    def __init__(self, code: str, *, rows_scanned: int = 0) -> None:
        super().__init__(code)
        self.rows_scanned = rows_scanned


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _state(
    component: str,
    *,
    presence: str,
    integrity: str,
    asof: str,
    coverage: str,
    reason_code: str | None,
    manifest_sha256: str | None = None,
    artifact_sha256: str | None = None,
    artifact_bytes: int | None = None,
    parquet_rows: int | None = None,
    parquet_data_rows_scanned: int = 0,
    parquet_columns: list[str] | None = None,
    source_id: str | None = None,
    row_scan: dict[str, Any] | None = None,
) -> dict[str, Any]:
    result = {
        "component": component,
        "presence": presence,
        "integrity": integrity,
        "asof": asof,
        "coverage": coverage,
        "reason_code": reason_code,
        "source_id": source_id,
        "manifest_sha256": manifest_sha256,
        "artifact_sha256": artifact_sha256,
        "artifact_bytes": artifact_bytes,
        "parquet_rows": parquet_rows,
        "parquet_data_rows_scanned": parquet_data_rows_scanned,
        "parquet_columns": parquet_columns,
        "feature_input_ready": (
            presence == "present"
            and integrity == "verified"
            and asof == "eligible"
            and (
                coverage == "complete"
                or (component in {"historical_weather", "fire_history"}
                    and coverage == "incomplete")
                or (component == "forecast" and coverage == "incomplete")
            )
        ),
    }
    if row_scan is not None:
        result["row_scan"] = row_scan
    return result


def _is_reparse_point(info: os.stat_result) -> bool:
    return (
        stat.S_ISLNK(info.st_mode)
        or bool(getattr(info, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
    )


def _confined_existing_path(path: Path, root: Path, field: str) -> Path:
    root = root.resolve(strict=True)
    absolute = Path(os.path.abspath(path))
    try:
        relative = absolute.relative_to(root)
    except ValueError as error:
        raise ValueError(f"{field}_outside_workspace") from error
    cursor = root
    for part in relative.parts:
        cursor = cursor / part
        try:
            info = cursor.lstat()
        except OSError as error:
            raise ValueError(f"{field}_unavailable") from error
        if _is_reparse_point(info):
            raise ValueError(f"{field}_reparse_point_forbidden")
        try:
            resolved = cursor.resolve(strict=True)
        except OSError as error:
            raise ValueError(f"{field}_unavailable") from error
        if not resolved.is_relative_to(root):
            raise ValueError(f"{field}_outside_workspace")
        cursor = resolved
    if cursor == root or not cursor.is_file():
        raise ValueError(f"{field}_not_regular_file")
    return cursor


def _relative_path(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field}_path_invalid")
    normalized = value.strip().replace("\\", "/")
    path = PurePosixPath(normalized)
    if (
        path.is_absolute()
        or ":" in normalized
        or any(part in {"", ".", ".."} for part in normalized.split("/"))
    ):
        raise ValueError(f"{field}_path_invalid")
    return path.as_posix()


def _stat_signature(info: os.stat_result) -> tuple[int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


def _sha256_open_handle(stream: Any, *, field: str) -> str:
    digest = hashlib.sha256()
    stream.seek(0)
    bytes_read = 0
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        bytes_read += len(chunk)
        if bytes_read > MAX_ARTIFACT_BYTES:
            raise ValueError(f"{field}_too_large")
        digest.update(chunk)
    stream.seek(0)
    return digest.hexdigest()


def _read_stable_bytes(path: Path, *, maximum: int, field: str) -> bytes:
    try:
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            path_before = path.stat()
            if _stat_signature(opened_before) != _stat_signature(path_before):
                raise ValueError(f"{field}_changed_before_read")
            if opened_before.st_size > maximum:
                raise ValueError(f"{field}_too_large")
            content = stream.read(maximum + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = path.stat()
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if len(content) > maximum:
        raise ValueError(f"{field}_too_large")
    if (
        _stat_signature(opened_before) != _stat_signature(opened_after)
        or _stat_signature(opened_after) != _stat_signature(path_after)
        or path_after.st_size != len(content)
    ):
        raise ValueError(f"{field}_changed_while_reading")
    return content


def _read_manifest(path: Path, root: Path, field: str) -> tuple[dict[str, Any], str]:
    manifest_path = _confined_existing_path(path, root, field)
    raw = _read_stable_bytes(
        manifest_path, maximum=MAX_MANIFEST_BYTES, field=field,
    )
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
        raise ValueError(f"{field}_invalid") from error
    if not isinstance(value, dict):
        raise ValueError(f"{field}_object_required")
    return value, hashlib.sha256(raw).hexdigest()


def _sha256_stable(
    path: Path,
    *,
    field: str,
) -> tuple[str, int, tuple[int, int, int, int]]:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            path_before = path.stat()
            if _stat_signature(opened_before) != _stat_signature(path_before):
                raise ValueError(f"{field}_changed_before_hashing")
            if opened_before.st_size > MAX_ARTIFACT_BYTES:
                raise ValueError(f"{field}_too_large")
            size = 0
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                size += len(chunk)
                if size > MAX_ARTIFACT_BYTES:
                    raise ValueError(f"{field}_too_large")
                digest.update(chunk)
            opened_after = os.fstat(stream.fileno())
        path_after = path.stat()
    except OSError as error:
        raise ValueError(f"{field}_unavailable") from error
    if (
        _stat_signature(opened_before) != _stat_signature(opened_after)
        or _stat_signature(opened_after) != _stat_signature(path_after)
        or size != path_after.st_size
    ):
        raise ValueError(f"{field}_changed_while_hashing")
    return digest.hexdigest(), size, _stat_signature(opened_after)


def _verify_artifact(
    *,
    base: Path,
    root: Path,
    relative_name: Any,
    expected_sha256: Any,
    expected_bytes: Any,
    field: str,
) -> tuple[Path, str, int, tuple[int, int, int, int]]:
    relative = _relative_path(relative_name, field)
    if not isinstance(expected_sha256, str) or not SHA256_RE.fullmatch(expected_sha256):
        raise ValueError(f"{field}_sha256_invalid")
    if (
        isinstance(expected_bytes, bool)
        or not isinstance(expected_bytes, int)
        or expected_bytes < 0
        or expected_bytes > MAX_ARTIFACT_BYTES
    ):
        raise ValueError(f"{field}_bytes_invalid")
    artifact_path = _confined_existing_path(base / Path(relative), root, field)
    actual_sha256, actual_bytes, signature = _sha256_stable(
        artifact_path, field=field,
    )
    if actual_bytes != expected_bytes:
        raise ValueError(f"{field}_size_mismatch")
    if actual_sha256 != expected_sha256:
        raise ValueError(f"{field}_sha256_mismatch")
    return artifact_path, actual_sha256, actual_bytes, signature


def _parquet_metadata(
    path: Path,
    *,
    root: Path,
    expected_signature: tuple[int, int, int, int],
    required_columns: set[str],
    field: str,
) -> tuple[int, list[str]]:
    safe_path = _confined_existing_path(path, root, field)
    try:
        import pyarrow.parquet as parquet
        with safe_path.open("rb") as source:
            signature_before = _stat_signature(os.fstat(source.fileno()))
            path_before = _stat_signature(safe_path.stat())
            if signature_before != expected_signature or path_before != expected_signature:
                raise ValueError(f"{field}_changed_after_hashing")
            parquet_file = parquet.ParquetFile(source)
            try:
                metadata = parquet_file.metadata
                columns = list(parquet_file.schema_arrow.names)
                if len(columns) != len(set(columns)):
                    raise ValueError(f"{field}_duplicate_columns")
                if not required_columns.issubset(set(columns)):
                    raise ValueError(f"{field}_required_columns_missing")
                rows = int(metadata.num_rows)
                if rows < 0 or rows > MAX_PARQUET_ROWS:
                    raise ValueError(f"{field}_row_count_out_of_range")
                signature_after = _stat_signature(os.fstat(source.fileno()))
                if signature_after != expected_signature:
                    raise ValueError(f"{field}_changed_while_reading_metadata")
            finally:
                parquet_file.close()
    except ImportError as error:
        raise ValueError("parquet_reader_unavailable") from error
    except ValueError:
        raise
    except Exception as error:
        raise ValueError(f"{field}_metadata_unreadable") from error
    path_after = _stat_signature(safe_path.stat())
    if path_after != expected_signature:
        raise ValueError(f"{field}_changed_while_reading_metadata")
    return rows, columns


def _scan_parquet_batches(
    path: Path,
    *,
    expected_signature: tuple[int, int, int, int],
    expected_sha256: str,
    required_columns: set[str],
    field: str,
    max_rows: int,
    on_batch: Any,
    collect_columns: dict[str, list[Any]] | None = None,
) -> tuple[int, list[str], int]:
    """Scan bounded batches from one hash-signature-pinned open file handle."""
    try:
        import pyarrow.parquet as parquet
    except ImportError as error:
        raise ValueError("parquet_reader_unavailable") from error

    rows_scanned = 0
    safe_path = _confined_existing_path(path, ROOT, field)
    if collect_columns is not None:
        for column in required_columns:
            collect_columns.setdefault(column, [])
    try:
        with safe_path.open("rb") as source:
            signature_before = _stat_signature(os.fstat(source.fileno()))
            path_before = _stat_signature(safe_path.stat())
            if signature_before != expected_signature or path_before != expected_signature:
                raise ValueError(f"{field}_changed_after_hashing")
            if (collect_columns is not None
                    and _sha256_open_handle(source, field=field) != expected_sha256):
                raise ValueError(f"{field}_sha256_changed_before_collection")
            parquet_file = parquet.ParquetFile(source)
            try:
                metadata = parquet_file.metadata
                columns = list(parquet_file.schema_arrow.names)
                if len(columns) != len(set(columns)):
                    raise ValueError(f"{field}_duplicate_columns")
                if not required_columns.issubset(set(columns)):
                    raise ValueError(f"{field}_required_columns_missing")
                rows = int(metadata.num_rows)
                if rows < 0 or rows > max_rows:
                    raise ValueError(f"{field}_row_count_out_of_range")
                for batch in parquet_file.iter_batches(
                    batch_size=ROW_SCAN_BATCH_SIZE,
                    columns=sorted(required_columns),
                ):
                    batch_rows = int(batch.num_rows)
                    rows_scanned += batch_rows
                    if rows_scanned > max_rows:
                        raise ValueError(f"{field}_row_count_out_of_range")
                    records = batch.to_pydict()
                    on_batch(records, batch_rows)
                    if collect_columns is not None:
                        for column in sorted(required_columns):
                            values = collect_columns.setdefault(column, [])
                            if not isinstance(values, list):
                                raise ValueError(f"{field}_collector_invalid")
                            values.extend(records[column])
                if rows_scanned != rows:
                    raise ValueError(f"{field}_row_count_mismatch")
                if (collect_columns is not None
                        and _sha256_open_handle(source, field=field) != expected_sha256):
                    raise ValueError(f"{field}_sha256_changed_while_collecting")
                signature_after = _stat_signature(os.fstat(source.fileno()))
                if signature_after != expected_signature:
                    raise ValueError(f"{field}_changed_while_scanning")
            finally:
                parquet_file.close()
        if _stat_signature(safe_path.stat()) != expected_signature:
            raise ValueError(f"{field}_changed_while_scanning")
    except ValueError as error:
        if isinstance(error, _SourceVerificationError):
            raise
        raise _SourceVerificationError(
            str(error), rows_scanned=rows_scanned,
        ) from error
    except Exception as error:
        raise _SourceVerificationError(
            f"{field}_rows_unreadable", rows_scanned=rows_scanned,
        ) from error
    return rows, columns, rows_scanned


def _scan_gold_mapping(
    path: Path,
    *,
    expected_rows: int,
    expected_signature: tuple[int, int, int, int],
    expected_sha256: str,
    grid_manifest: dict[str, Any],
    collect_columns: dict[str, list[Any]] | None = None,
) -> tuple[
    int, int, str, int, list[dict[str, str]], set[str], set[str],
    dict[tuple[int, int], str], dict[str, float],
]:
    """Read bounded Gold mapping columns and recompute the eligible-cell pin."""
    try:
        import pyarrow.parquet as parquet
    except ImportError as error:
        raise ValueError("parquet_reader_unavailable") from error
    grid_version = grid_manifest.get("grid_version")
    crs = grid_manifest.get("crs")
    threshold_value = grid_manifest.get("forest_threshold")
    expected_eligible = grid_manifest.get("forest_eligible_cells")
    expected_candidates = grid_manifest.get("candidate_cells")
    if not isinstance(grid_version, str) or not grid_version.strip():
        raise ValueError("gold_grid_version_missing")
    if crs != GOLD_GRID_CRS:
        raise ValueError("gold_grid_crs_mismatch")
    grid_definition: dict[str, float] = {}
    for name, key in (
        ("origin_x_m", "origin_x_m"),
        ("origin_y_m", "origin_y_m"),
        ("size_m", "size_m"),
    ):
        value = grid_manifest.get(key)
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not math.isfinite(float(value))):
            raise ValueError(f"gold_grid_{name}_invalid")
        grid_definition[name] = float(value)
    if grid_definition["size_m"] <= 0:
        raise ValueError("gold_grid_size_m_invalid")
    if (isinstance(threshold_value, bool)
            or not isinstance(threshold_value, (int, float))
            or not math.isfinite(float(threshold_value))
            or not 0 <= float(threshold_value) <= 1):
        raise ValueError("gold_forest_threshold_invalid")
    if (isinstance(expected_eligible, bool)
            or not isinstance(expected_eligible, int)
            or expected_eligible < 1
            or expected_eligible > MAX_GOLD_GRID_ROWS):
        raise ValueError("gold_eligible_grid_count_invalid")
    if (isinstance(expected_candidates, bool)
            or not isinstance(expected_candidates, int)
            or expected_candidates != expected_rows):
        raise ValueError("gold_candidate_grid_count_mismatch")
    if expected_rows < 1 or expected_rows > MAX_GOLD_GRID_ROWS:
        raise ValueError("gold_grid_row_count_out_of_range")

    columns = [
        "grid_id", "grid_version", "weather_grid_id", "ix", "iy",
        "grid_origin_x_m", "grid_origin_y_m", "spatial_resolution_m",
        "forest_fraction", "elevation_center_m", "slope_estimate_deg",
        "center_lat", "center_lon",
        "forest_valid_pixels", "forest_treecover_pixels", "forest_coverage_status",
    ]
    seen_grid_ids: set[str] = set()
    seen_grid_indexes: set[tuple[int, int]] = set()
    candidate_weather_ids: set[str] = set()
    candidate_grid_index: dict[tuple[int, int], str] = {}
    eligible_cells: list[dict[str, Any]] = []
    rows_seen = 0
    rows_loaded = 0
    unknown_forest_rows = 0

    def finite_number(value: Any, field: str) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"gold_{field}_invalid")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"gold_{field}_invalid")
        return number

    try:
        safe_path = _confined_existing_path(path, ROOT, "gold_grid")
        with safe_path.open("rb") as source:
            signature_before = _stat_signature(os.fstat(source.fileno()))
            path_before = _stat_signature(safe_path.stat())
            if signature_before != expected_signature or path_before != expected_signature:
                raise ValueError("gold_grid_changed_after_hashing")
            if (collect_columns is not None
                    and _sha256_open_handle(source, field="gold_grid") != expected_sha256):
                raise ValueError("gold_grid_sha256_changed_before_collection")
            parquet_file = parquet.ParquetFile(source)
            try:
                for batch in parquet_file.iter_batches(batch_size=16_384, columns=columns):
                    records = batch.to_pydict()
                    batch_size = batch.num_rows
                    rows_loaded += batch_size
                    for offset in range(batch_size):
                        grid_id = records["grid_id"][offset]
                        row_grid_version = records["grid_version"][offset]
                        weather_grid_id = records["weather_grid_id"][offset]
                        if (not isinstance(grid_id, str) or not grid_id.strip()
                                or not isinstance(weather_grid_id, str)
                                or not weather_grid_id.strip()
                                or row_grid_version != grid_version
                                or grid_id in seen_grid_ids):
                            raise ValueError("gold_grid_identity_or_mapping_invalid")
                        seen_grid_ids.add(grid_id)
                        candidate_weather_ids.add(weather_grid_id)
                        ix_raw = records["ix"][offset]
                        iy_raw = records["iy"][offset]
                        if (isinstance(ix_raw, bool) or not isinstance(ix_raw, int)
                                or isinstance(iy_raw, bool) or not isinstance(iy_raw, int)):
                            raise ValueError("gold_grid_index_invalid")
                        grid_index = (ix_raw, iy_raw)
                        if grid_index in seen_grid_indexes:
                            raise ValueError("gold_grid_index_duplicate")
                        seen_grid_indexes.add(grid_index)
                        row_origin_x = finite_number(
                            records["grid_origin_x_m"][offset], "grid_origin_x_m",
                        )
                        row_origin_y = finite_number(
                            records["grid_origin_y_m"][offset], "grid_origin_y_m",
                        )
                        row_size = finite_number(
                            records["spatial_resolution_m"][offset],
                            "spatial_resolution_m",
                        )
                        if (row_origin_x != grid_definition["origin_x_m"]
                                or row_origin_y != grid_definition["origin_y_m"]
                                or row_size != grid_definition["size_m"]):
                            raise ValueError("gold_grid_definition_row_mismatch")
                        candidate_grid_index[grid_index] = grid_id
                        forest_fraction_raw = records["forest_fraction"][offset]
                        valid_pixels = records["forest_valid_pixels"][offset]
                        treecover_pixels = records["forest_treecover_pixels"][offset]
                        coverage_status = records["forest_coverage_status"][offset]
                        if (isinstance(valid_pixels, bool)
                                or not isinstance(valid_pixels, int)
                                or valid_pixels < 0
                                or isinstance(treecover_pixels, bool)
                                or not isinstance(treecover_pixels, int)
                                or not 0 <= treecover_pixels <= valid_pixels):
                            raise ValueError("gold_forest_pixel_count_invalid")
                        if forest_fraction_raw is None:
                            if (coverage_status != "no_valid_classified_pixel"
                                    or valid_pixels != 0 or treecover_pixels != 0):
                                raise ValueError("gold_forest_fraction_missing_semantics_invalid")
                            forest_fraction = None
                            unknown_forest_rows += 1
                        else:
                            forest_fraction = finite_number(
                                forest_fraction_raw, "forest_fraction",
                            )
                            if (coverage_status != "valid_pixels" or valid_pixels < 1
                                    or not math.isclose(
                                        forest_fraction,
                                        treecover_pixels / valid_pixels,
                                        rel_tol=1e-7,
                                        abs_tol=1e-8,
                                    )):
                                raise ValueError("gold_forest_fraction_provenance_invalid")
                        finite_number(records["elevation_center_m"][offset], "elevation")
                        slope = finite_number(
                            records["slope_estimate_deg"][offset], "slope",
                        )
                        latitude = finite_number(records["center_lat"][offset], "latitude")
                        longitude = finite_number(records["center_lon"][offset], "longitude")
                        if ((forest_fraction is not None
                             and not 0 <= forest_fraction <= 1)
                                or not 0 <= slope <= 90
                                or not -90 <= latitude <= 90
                                or not -180 <= longitude <= 180):
                            raise ValueError("gold_grid_static_value_out_of_range")
                        if (forest_fraction is not None
                                and forest_fraction >= float(threshold_value)):
                            eligible_cells.append({
                                "grid_id": grid_id,
                                "weather_grid_id": weather_grid_id,
                                "ix": ix_raw,
                                "iy": iy_raw,
                            })
                    if collect_columns is not None:
                        for column in columns:
                            values = collect_columns.setdefault(column, [])
                            if not isinstance(values, list):
                                raise ValueError("gold_grid_collector_invalid")
                            values.extend(records[column])
                    rows_seen += batch_size
                    if rows_seen > MAX_GOLD_GRID_ROWS:
                        raise ValueError("gold_grid_row_count_out_of_range")
                if (collect_columns is not None
                        and _sha256_open_handle(source, field="gold_grid") != expected_sha256):
                    raise ValueError("gold_grid_sha256_changed_while_collecting")
                signature_after = _stat_signature(os.fstat(source.fileno()))
                if signature_after != expected_signature:
                    raise ValueError("gold_grid_changed_while_scanning")
            finally:
                parquet_file.close()
        signature_after = _stat_signature(safe_path.stat())
        if signature_after != expected_signature:
            raise ValueError("gold_grid_changed_while_scanning")
    except ValueError as error:
        if isinstance(error, _SourceVerificationError):
            raise
        raise _SourceVerificationError(
            str(error), rows_scanned=rows_loaded,
        ) from error
    except Exception as error:
        raise _SourceVerificationError(
            "gold_grid_rows_unreadable", rows_scanned=rows_loaded,
        ) from error

    if rows_seen != expected_rows:
        raise _SourceVerificationError(
            "gold_grid_row_count_mismatch", rows_scanned=rows_loaded,
        )
    if len(eligible_cells) != expected_eligible:
        raise _SourceVerificationError(
            "gold_grid_eligible_cell_count_mismatch", rows_scanned=rows_loaded,
        )
    payload = {
        "grid_version": grid_version,
        "forest_threshold": float(threshold_value),
        "grid_definition": grid_definition,
        "eligible_cells": sorted(
            eligible_cells,
            key=lambda cell: (cell["grid_id"], cell["ix"], cell["iy"]),
        ),
    }
    canonical = json.dumps(
        payload, ensure_ascii=False, allow_nan=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return (
        rows_seen, len(eligible_cells), hashlib.sha256(canonical).hexdigest(),
        unknown_forest_rows, eligible_cells, candidate_weather_ids, seen_grid_ids,
        candidate_grid_index, grid_definition,
    )


def _verify_attestation_file(
    *,
    base: Path,
    relative_name: Any,
    expected_sha256: Any,
    field: str,
) -> str:
    relative = _relative_path(relative_name, field)
    if not isinstance(expected_sha256, str) or not SHA256_RE.fullmatch(expected_sha256):
        raise ValueError(f"{field}_sha256_invalid")
    path = _confined_existing_path(base / Path(relative), ROOT, field)
    raw = _read_stable_bytes(path, maximum=MAX_MANIFEST_BYTES, field=field)
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected_sha256:
        raise ValueError(f"{field}_sha256_mismatch")
    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=_strict_object)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as error:
        raise ValueError(f"{field}_invalid") from error
    if not isinstance(parsed, dict):
        raise ValueError(f"{field}_object_required")
    return actual


def _find_gold_grid_entry(manifest: dict[str, Any], expected_path: str) -> dict[str, Any]:
    outputs = manifest.get("outputs")
    if not isinstance(outputs, list):
        raise ValueError("gold_output_inventory_missing")
    matches = []
    expected = expected_path.replace("\\", "/").casefold()
    for item in outputs:
        if not isinstance(item, dict):
            continue
        try:
            name = _relative_path(item.get("name"), "gold_grid").casefold()
        except ValueError:
            continue
        if name == expected:
            matches.append(item)
    if len(matches) != 1:
        raise ValueError("gold_grid_manifest_entry_missing_or_duplicate")
    return matches[0]


def _parse_utc(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field}_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.astimezone(timezone.utc)


def _parse_row_utc(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError(f"{field}_invalid") from error
    else:
        raise ValueError(f"{field}_invalid")
    try:
        offset = parsed.utcoffset()
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field}_invalid") from error
    if parsed.tzinfo is None or offset != timedelta(0):
        raise ValueError(f"{field}_must_be_utc")
    return parsed.astimezone(timezone.utc)


def _row_id(value: Any, field: str) -> str:
    if not isinstance(value, str) or not SAFE_ID_RE.fullmatch(value):
        raise ValueError(f"{field}_invalid")
    return value


def _row_finite(value: Any, field: str) -> bool:
    if value is None:
        return False
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field}_invalid")
    return math.isfinite(float(value))


def _row_availability_status(
    component: str,
    *,
    method: str,
    source_available: datetime | None,
    retrieved: datetime,
    available: datetime,
    issue_time: datetime,
) -> tuple[bool, bool, bool]:
    if method not in ALLOWED_AVAILABILITY_METHODS:
        raise ValueError(f"{component}_row_availability_method_unsupported")
    if method == "verified_provider_publication":
        if source_available is None or available != source_available:
            raise ValueError(f"{component}_row_publication_time_mismatch")
    elif method == "contemporaneous_capture_with_attested_utc_clock":
        if source_available is not None:
            raise ValueError(f"{component}_source_available_must_be_null_for_capture")
        if available != retrieved:
            raise ValueError(f"{component}_row_capture_time_mismatch")
    return (
        available > issue_time,
        retrieved > issue_time,
        source_available is not None and source_available > issue_time,
    )


def _inspect_gold(
    gold_run_id: str | None,
    issue_time: datetime,
    *,
    feature_frame_collector: dict[str, dict[str, list[Any]]] | None = None,
    proof_context: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if gold_run_id is None:
        return _state(
            "gold", presence="absent", integrity="not_checked", asof="unproven",
            coverage="not_evaluated", reason_code="gold_run_id_not_selected",
        )
    if not isinstance(gold_run_id, str) or not SAFE_ID_RE.fullmatch(gold_run_id):
        return _state(
            "gold", presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated", reason_code="gold_run_id_invalid",
        )
    gold_dir = WILDFIRE_ROOT / gold_run_id
    manifest_path = gold_dir / "manifest.json"
    try:
        if not gold_dir.exists():
            return _state(
                "gold", presence="absent", integrity="not_checked", asof="unproven",
                coverage="not_evaluated", reason_code="gold_bundle_missing",
            )
        manifest, manifest_sha = _read_manifest(manifest_path, ROOT, "gold_manifest")
        if manifest.get("status") != "complete" or manifest.get("run_id") != gold_run_id:
            return _state(
                "gold", presence="present", integrity="invalid", asof="unproven",
                coverage="not_evaluated", reason_code="gold_manifest_not_complete",
                manifest_sha256=manifest_sha, source_id=gold_run_id,
            )
        expected_rel = (Path("data") / "wildfire_risk" / gold_run_id
                        / "gold" / "grid_5000m.parquet").as_posix()
        grid_entry = _find_gold_grid_entry(manifest, expected_rel)
        grid_path, grid_sha, grid_bytes, grid_signature = _verify_artifact(
            base=ROOT,
            root=ROOT,
            relative_name=expected_rel,
            expected_sha256=grid_entry.get("sha256"),
            expected_bytes=grid_entry.get("bytes"),
            field="gold_grid",
        )
        rows, columns = _parquet_metadata(
            grid_path, root=ROOT, expected_signature=grid_signature,
            required_columns=GOLD_GRID_COLUMNS,
            field="gold_grid",
        )
        grid = manifest.get("grid")
        grid = grid if isinstance(grid, dict) else {}
        collected_grid_columns: dict[str, list[Any]] | None = (
            {} if feature_frame_collector is not None else None
        )
        (rows_scanned, eligible_count, mapping_sha, unknown_forest_rows,
         eligible_cells, candidate_weather_ids, candidate_grid_ids,
         candidate_grid_index, grid_definition) = _scan_gold_mapping(
            grid_path, expected_rows=rows, expected_signature=grid_signature,
            expected_sha256=grid_sha, grid_manifest=grid,
            collect_columns=collected_grid_columns,
        )
        forest_source = manifest.get("forest_source")
        forest_source = forest_source if isinstance(forest_source, dict) else {}
        release_raw = forest_source.get("release_date_utc")
        release_upper = None
        if isinstance(release_raw, str):
            try:
                release_date = date.fromisoformat(release_raw)
                release_upper = datetime.combine(
                    release_date + timedelta(days=1), time.min, tzinfo=timezone.utc,
                )
            except ValueError:
                release_upper = None
        if release_upper is not None and issue_time < release_upper:
            asof = "ineligible"
            reason = "gold_static_layer_released_after_issue"
        else:
            # The manifest has no conservative release bound for every terrain
            # input and only date precision for WorldCover.
            asof = "unproven"
            reason = "gold_static_layer_release_upper_bound_unverified"
        state = _state(
            "gold",
            presence="present",
            integrity="verified",
            asof=asof,
            coverage="incomplete" if unknown_forest_rows else "complete",
            reason_code=(
                "gold_forest_mask_incomplete" if unknown_forest_rows else reason
            ),
            manifest_sha256=manifest_sha,
            artifact_sha256=grid_sha,
            artifact_bytes=grid_bytes,
            parquet_rows=rows,
            parquet_data_rows_scanned=rows_scanned,
            parquet_columns=columns,
            source_id=gold_run_id,
        ) | {
            "grid_version": grid.get("grid_version"),
            "crs": grid.get("crs"),
            "grid_origin_x_m": grid_definition["origin_x_m"],
            "grid_origin_y_m": grid_definition["origin_y_m"],
            "grid_size_m": grid_definition["size_m"],
            "forest_threshold": grid.get("forest_threshold"),
            "eligible_grid_count": eligible_count,
            "eligible_grid_mapping_sha256": mapping_sha,
            "unknown_forest_mask_rows": unknown_forest_rows,
            "coverage_reason_code": (
                "gold_forest_mask_incomplete" if unknown_forest_rows else None
            ),
            "asof_reason_code": reason,
            "worldcover_release_upper_bound_utc": (
                release_upper.isoformat().replace("+00:00", "Z")
                if release_upper else None
            ),
            "static_layer_release_upper_bound_utc": None,
            "static_layer_asof_status": asof,
            "source_asof_status": manifest.get("feature_policy"),
        }
        state["_eligible_cells"] = eligible_cells
        state["_candidate_grid_ids"] = sorted(candidate_grid_ids)
        state["_candidate_weather_grid_ids"] = sorted(candidate_weather_ids)
        state["_candidate_grid_index"] = candidate_grid_index
        state["_grid_definition"] = grid_definition
        if feature_frame_collector is not None and collected_grid_columns is not None:
            feature_frame_collector["gold_grid"] = collected_grid_columns
        if proof_context is not None:
            proof_context["gold"] = {
                "manifest": manifest,
                "manifest_sha256": manifest_sha,
                "artifact_relative_path": expected_rel,
                "artifact_sha256": grid_sha,
                "artifact_bytes": grid_bytes,
            }
        return state
    except (OSError, OverflowError, ValueError, TypeError) as error:
        return _state(
            "gold", presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated",
            reason_code=str(error)[:96] or "gold_manifest_invalid",
            manifest_sha256=locals().get("manifest_sha"),
            artifact_sha256=locals().get("grid_sha"),
            artifact_bytes=locals().get("grid_bytes"),
            parquet_rows=locals().get("rows"),
            parquet_data_rows_scanned=getattr(error, "rows_scanned", 0),
            parquet_columns=locals().get("columns"),
            source_id=gold_run_id,
        )


def _weather_coverage_summary(
    finite_hour_masks: dict[str, dict[str, int]],
    *,
    expected_weather_ids: set[str],
    minimum: int,
) -> tuple[dict[str, Any], bool]:
    by_variable: dict[str, dict[str, int]] = {}
    complete = bool(expected_weather_ids)
    for column in WEATHER_VALUE_COLUMNS:
        finite_counts = [
            finite_hour_masks.get(weather_id, {}).get(column, 0).bit_count()
            for weather_id in expected_weather_ids
        ]
        qualifying = sum(count >= minimum for count in finite_counts)
        by_variable[column] = {
            "weather_grid_ids_meeting_minimum": qualifying,
            "weather_grid_ids_expected": len(expected_weather_ids),
            "minimum_finite_distinct_hours": min(finite_counts, default=0),
            "required_finite_distinct_hours": minimum,
        }
        complete = complete and qualifying == len(expected_weather_ids)
    return by_variable, complete


def _scan_forecast_rows(
    path: Path,
    *,
    expected_signature: tuple[int, int, int, int],
    expected_sha256: str,
    issue_time: datetime,
    expected_weather_ids: set[str],
    candidate_weather_ids: set[str],
    manifest_availability_method: Any,
    collect_columns: dict[str, list[Any]] | None = None,
) -> tuple[int, list[str], int, dict[str, Any]]:
    if not expected_weather_ids:
        raise ValueError("forecast_gold_weather_mapping_unavailable")
    if manifest_availability_method not in ALLOWED_AVAILABILITY_METHODS:
        raise ValueError("forecast_availability_method_unsupported")
    finite_hour_masks: dict[str, dict[str, int]] = {}
    seen_hour_masks: dict[str, int] = {}
    available_after_issue = False
    retrieved_after_issue = False
    source_available_after_issue = False
    noncontributing_late_rows = 0
    target_end = issue_time + timedelta(hours=24)

    def on_batch(records: dict[str, list[Any]], batch_rows: int) -> None:
        nonlocal available_after_issue, retrieved_after_issue
        nonlocal source_available_after_issue, noncontributing_late_rows
        for offset in range(batch_rows):
            weather_id = _row_id(
                records["weather_grid_id"][offset], "forecast_weather_grid_id",
            )
            if weather_id not in candidate_weather_ids:
                raise ValueError("forecast_weather_grid_not_in_gold")
            row_issue = _parse_row_utc(
                records["issue_time_utc"][offset], "forecast_row_issue_time",
            )
            if row_issue != issue_time:
                raise ValueError("forecast_row_issue_time_mismatch")
            valid_time = _parse_row_utc(
                records["valid_time_utc"][offset], "forecast_valid_time",
            )
            offset_seconds = (valid_time - issue_time).total_seconds()
            if (not 0 <= offset_seconds < 24 * 3600
                    or offset_seconds % 3600 != 0):
                raise ValueError("forecast_valid_time_outside_or_off_hour_window")
            hour_index = int(offset_seconds // 3600)
            hour_bit = 1 << hour_index
            if seen_hour_masks.get(weather_id, 0) & hour_bit:
                raise ValueError("forecast_duplicate_weather_hour")
            seen_hour_masks[weather_id] = seen_hour_masks.get(weather_id, 0) | hour_bit
            row_method = records["availability_method"][offset]
            if row_method != manifest_availability_method:
                raise ValueError("forecast_row_availability_method_mismatch")
            source_raw = records["source_available_at_utc"][offset]
            if row_method == "contemporaneous_capture_with_attested_utc_clock":
                if source_raw is not None:
                    raise ValueError(
                        "forecast_source_available_must_be_null_for_capture"
                    )
                source_available = None
            else:
                source_available = _parse_row_utc(
                    source_raw, "forecast_row_source_available_at",
                )
            retrieved_at = _parse_row_utc(
                records["retrieved_at_utc"][offset], "forecast_row_retrieved_at",
            )
            available_at = _parse_row_utc(
                records["available_at_utc"][offset], "forecast_row_available_at",
            )
            (row_available_after, row_retrieved_after,
             row_source_after) = _row_availability_status(
                "forecast", method=row_method, source_available=source_available,
                retrieved=retrieved_at, available=available_at,
                issue_time=issue_time,
            )
            if weather_id in expected_weather_ids:
                available_after_issue = available_after_issue or row_available_after
                retrieved_after_issue = retrieved_after_issue or row_retrieved_after
                source_available_after_issue = (
                    source_available_after_issue or row_source_after
                )
            elif row_available_after:
                noncontributing_late_rows += 1
            for column in WEATHER_VALUE_COLUMNS:
                finite = _row_finite(
                    records[column][offset], f"forecast_{column}",
                )
                if weather_id in expected_weather_ids and finite:
                    masks = finite_hour_masks.setdefault(
                        weather_id,
                        {name: 0 for name in WEATHER_VALUE_COLUMNS},
                    )
                    masks[column] |= hour_bit

    rows, columns, scanned = _scan_parquet_batches(
        path, expected_signature=expected_signature,
        expected_sha256=expected_sha256,
        required_columns=FORECAST_COLUMNS, field="forecast_hourly",
        max_rows=MAX_BUNDLE_ROW_SCAN_ROWS, on_batch=on_batch,
        collect_columns=collect_columns,
    )
    by_variable, complete = _weather_coverage_summary(
        finite_hour_masks, expected_weather_ids=expected_weather_ids, minimum=24,
    )
    coverage = {
        "status": "complete" if complete else "incomplete",
        "window_start_utc": issue_time.isoformat().replace("+00:00", "Z"),
        "window_end_exclusive_utc": target_end.isoformat().replace("+00:00", "Z"),
        "weather_grid_ids_expected": len(expected_weather_ids),
        "by_variable": by_variable,
    }
    row_scan = {
        "status": "verified",
        "rows_scanned": scanned,
        "coverage": coverage,
        "available_at_after_issue_time": available_after_issue,
        "retrieved_at_after_issue_time": retrieved_after_issue,
        "source_available_at_after_issue_time": source_available_after_issue,
        "noncontributing_rows_available_after_issue_time": noncontributing_late_rows,
        "availability_gate_scope": "eligible_weather_ids_contributing_to_features",
        "transformer_interface_compatible": True,
        "transformer_provenance_fields_scanned": True,
        "transformer_provenance_fields_required": [
            "source_available_at_utc", "retrieved_at_utc", "availability_method",
        ],
        "missing_transformer_provenance_columns": [],
        "availability_proof": "unproven_without_trusted_provider_or_clock_verifier",
    }
    return rows, columns, scanned, row_scan


def _scan_historical_weather_rows(
    path: Path,
    *,
    expected_signature: tuple[int, int, int, int],
    expected_sha256: str,
    issue_time: datetime,
    expected_weather_ids: set[str],
    candidate_weather_ids: set[str],
    manifest_availability_method: Any,
    collect_columns: dict[str, list[Any]] | None = None,
) -> tuple[int, list[str], int, dict[str, Any]]:
    if not expected_weather_ids:
        raise ValueError("historical_weather_gold_weather_mapping_unavailable")
    if not isinstance(manifest_availability_method, str) or not manifest_availability_method:
        raise ValueError("historical_weather_availability_method_invalid")
    finite_masks_24h: dict[str, dict[str, int]] = {}
    finite_masks_7d: dict[str, dict[str, int]] = {}
    seen_hour_masks: dict[str, int] = {}
    start_7d = issue_time - timedelta(days=7)
    start_24h = issue_time - timedelta(hours=24)
    availability_after_issue = False
    retrieved_after_issue = False
    source_available_after_issue = False
    noncontributing_late_rows = 0

    def on_batch(records: dict[str, list[Any]], batch_rows: int) -> None:
        nonlocal availability_after_issue, retrieved_after_issue
        nonlocal source_available_after_issue, noncontributing_late_rows
        for offset in range(batch_rows):
            weather_id = _row_id(
                records["weather_grid_id"][offset], "historical_weather_grid_id",
            )
            if weather_id not in candidate_weather_ids:
                raise ValueError("historical_weather_grid_not_in_gold")
            valid_time = _parse_row_utc(
                records["valid_time_utc"][offset], "historical_weather_valid_time",
            )
            offset_seconds_7d = (valid_time - start_7d).total_seconds()
            if (not 0 <= offset_seconds_7d < 7 * 24 * 3600
                    or offset_seconds_7d % 3600 != 0):
                raise ValueError("historical_weather_valid_time_outside_or_off_hour_window")
            hour_index_7d = int(offset_seconds_7d // 3600)
            hour_bit_7d = 1 << hour_index_7d
            if seen_hour_masks.get(weather_id, 0) & hour_bit_7d:
                raise ValueError("historical_weather_duplicate_hour")
            seen_hour_masks[weather_id] = (
                seen_hour_masks.get(weather_id, 0) | hour_bit_7d
            )
            row_method = records["availability_method"][offset]
            source_raw = records["source_available_at_utc"][offset]
            if row_method == "contemporaneous_capture_with_attested_utc_clock":
                if source_raw is not None:
                    raise ValueError(
                        "historical_weather_source_available_must_be_null_for_capture"
                    )
                source_available = None
            else:
                source_available = (
                    None if source_raw is None else _parse_row_utc(
                        source_raw, "historical_weather_row_source_available_at",
                    )
                )
            retrieved = _parse_row_utc(
                records["retrieved_at_utc"][offset],
                "historical_weather_row_retrieved_at",
            )
            available = _parse_row_utc(
                records["available_at_utc"][offset],
                "historical_weather_row_available_at",
            )
            if row_method != manifest_availability_method:
                raise ValueError("historical_weather_row_availability_method_mismatch")
            (row_available_after, row_retrieved_after,
             row_source_after) = _row_availability_status(
                "historical_weather", method=row_method,
                source_available=source_available, retrieved=retrieved,
                available=available, issue_time=issue_time,
            )
            if weather_id not in expected_weather_ids:
                if row_available_after:
                    noncontributing_late_rows += 1
                for column in WEATHER_VALUE_COLUMNS:
                    _row_finite(records[column][offset], f"historical_weather_{column}")
                continue
            availability_after_issue = (
                availability_after_issue or row_available_after
            )
            retrieved_after_issue = retrieved_after_issue or row_retrieved_after
            source_available_after_issue = (
                source_available_after_issue or row_source_after
            )
            for column in WEATHER_VALUE_COLUMNS:
                finite = _row_finite(
                    records[column][offset], f"historical_weather_{column}",
                )
                if finite:
                    masks_7d = finite_masks_7d.setdefault(
                        weather_id,
                        {name: 0 for name in WEATHER_VALUE_COLUMNS},
                    )
                    masks_7d[column] |= hour_bit_7d
                    if valid_time >= start_24h:
                        masks_24h = finite_masks_24h.setdefault(
                            weather_id,
                            {name: 0 for name in WEATHER_VALUE_COLUMNS},
                        )
                        hour_index_24h = int(
                            (valid_time - start_24h).total_seconds() // 3600
                        )
                        masks_24h[column] |= 1 << hour_index_24h

    rows, columns, scanned = _scan_parquet_batches(
        path, expected_signature=expected_signature,
        expected_sha256=expected_sha256,
        required_columns=HISTORICAL_WEATHER_COLUMNS,
        field="historical_weather_parquet",
        max_rows=MAX_BUNDLE_ROW_SCAN_ROWS, on_batch=on_batch,
        collect_columns=collect_columns,
    )
    by_variable_24h, complete_24h = _weather_coverage_summary(
        finite_masks_24h, expected_weather_ids=expected_weather_ids, minimum=22,
    )
    by_variable_7d, complete_7d = _weather_coverage_summary(
        finite_masks_7d, expected_weather_ids=expected_weather_ids, minimum=152,
    )
    row_scan = {
        "status": "verified",
        "rows_scanned": scanned,
        "coverage": {
            "status": "complete" if complete_24h and complete_7d else "incomplete",
            "prev24h": {
                "window_start_utc": start_24h.isoformat().replace("+00:00", "Z"),
                "window_end_exclusive_utc": issue_time.isoformat().replace("+00:00", "Z"),
                "minimum_finite_distinct_hours": 22,
                "by_variable": by_variable_24h,
            },
            "prev7d": {
                "window_start_utc": start_7d.isoformat().replace("+00:00", "Z"),
                "window_end_exclusive_utc": issue_time.isoformat().replace("+00:00", "Z"),
                "minimum_finite_distinct_hours": 152,
                "by_variable": by_variable_7d,
            },
            "weather_grid_ids_expected": len(expected_weather_ids),
        },
        "availability_after_issue_time": availability_after_issue,
        "retrieved_after_issue_time": retrieved_after_issue,
        "source_available_after_issue_time": source_available_after_issue,
        "noncontributing_rows_available_after_issue_time": noncontributing_late_rows,
        "availability_gate_scope": "eligible_weather_ids_contributing_to_features",
        "availability_proof": "unproven_without_trusted_provider_or_clock_verifier",
    }
    return rows, columns, scanned, row_scan


def _scan_fire_history_rows(
    path: Path,
    *,
    expected_signature: tuple[int, int, int, int],
    expected_sha256: str,
    issue_time: datetime,
    candidate_grid_ids: set[str],
    eligible_grid_ids: set[str],
    candidate_grid_index: dict[tuple[int, int], str],
    grid_origin_x_m: float,
    grid_origin_y_m: float,
    grid_size_m: float,
    manifest_availability_method: Any,
    snapshot_complete_claim: Any,
    collect_columns: dict[str, list[Any]] | None = None,
) -> tuple[int, list[str], int, dict[str, Any]]:
    if not candidate_grid_ids:
        raise ValueError("fire_history_gold_grid_mapping_unavailable")
    if not candidate_grid_index or not math.isfinite(grid_size_m) or grid_size_m <= 0:
        raise ValueError("fire_history_gold_grid_geometry_unavailable")
    if not isinstance(manifest_availability_method, str) or not manifest_availability_method:
        raise ValueError("fire_history_availability_method_invalid")
    try:
        from pyproj import Transformer
    except ImportError as error:
        raise ValueError("fire_history_coordinate_transform_unavailable") from error
    try:
        coordinate_transform = Transformer.from_crs(
            "EPSG:4326", GOLD_GRID_CRS, always_xy=True,
        )
    except Exception as error:
        raise ValueError("fire_history_coordinate_transform_unavailable") from error
    start_7d = issue_time - timedelta(days=7)
    seen_ids: set[str] = set()
    observed_grid_ids: set[str] = set()
    availability_after_issue = False
    retrieved_after_issue = False
    source_available_after_issue = False
    rows_in_prev24h = 0

    def on_batch(records: dict[str, list[Any]], batch_rows: int) -> None:
        nonlocal availability_after_issue, retrieved_after_issue
        nonlocal source_available_after_issue, rows_in_prev24h
        for offset in range(batch_rows):
            detection_id = _row_id(
                records["detection_id"][offset], "fire_history_detection_id",
            )
            if detection_id in seen_ids:
                raise ValueError("fire_history_duplicate_detection_id")
            seen_ids.add(detection_id)
            grid_id = _row_id(records["grid_id"][offset], "fire_history_grid_id")
            if grid_id not in candidate_grid_ids:
                raise ValueError("fire_history_grid_not_in_gold")
            latitude = records["latitude"][offset]
            longitude = records["longitude"][offset]
            if not _row_finite(latitude, "fire_history_latitude") or not _row_finite(
                longitude, "fire_history_longitude",
            ):
                raise ValueError("fire_history_coordinates_invalid")
            latitude = float(latitude)
            longitude = float(longitude)
            if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
                raise ValueError("fire_history_coordinates_out_of_range")
            projected_x, projected_y = coordinate_transform.transform(
                longitude, latitude,
            )
            if not math.isfinite(projected_x) or not math.isfinite(projected_y):
                raise ValueError("fire_history_projected_coordinate_invalid")
            ix = math.floor((projected_x - grid_origin_x_m) / grid_size_m)
            iy = math.floor((projected_y - grid_origin_y_m) / grid_size_m)
            if candidate_grid_index.get((ix, iy)) != grid_id:
                raise ValueError("fire_history_coordinate_grid_mismatch")
            event_time = _parse_row_utc(
                records["event_time_utc"][offset], "fire_history_event_time",
            )
            if not start_7d <= event_time < issue_time:
                raise ValueError("fire_history_event_outside_window")
            row_method = records["availability_method"][offset]
            source_raw = records["source_available_at_utc"][offset]
            if row_method == "contemporaneous_capture_with_attested_utc_clock":
                if source_raw is not None:
                    raise ValueError(
                        "fire_history_source_available_must_be_null_for_capture"
                    )
                source_available = None
            else:
                source_available = (
                    None if source_raw is None else _parse_row_utc(
                        source_raw, "fire_history_row_source_available_at",
                    )
                )
            retrieved = _parse_row_utc(
                records["retrieved_at_utc"][offset],
                "fire_history_row_retrieved_at",
            )
            available = _parse_row_utc(
                records["available_at_utc"][offset],
                "fire_history_row_available_at",
            )
            if row_method != manifest_availability_method:
                raise ValueError("fire_history_row_availability_method_mismatch")
            (row_available_after, row_retrieved_after,
             row_source_after) = _row_availability_status(
                "fire_history", method=manifest_availability_method,
                source_available=source_available, retrieved=retrieved,
                available=available, issue_time=issue_time,
            )
            availability_after_issue = availability_after_issue or row_available_after
            retrieved_after_issue = retrieved_after_issue or row_retrieved_after
            source_available_after_issue = (
                source_available_after_issue or row_source_after
            )
            observed_grid_ids.add(grid_id)
            if event_time >= issue_time - timedelta(hours=24):
                rows_in_prev24h += 1

    rows, columns, scanned = _scan_parquet_batches(
        path, expected_signature=expected_signature,
        expected_sha256=expected_sha256,
        required_columns=FIRE_HISTORY_COLUMNS, field="fire_history_parquet",
        max_rows=MAX_FIRE_ROW_SCAN_ROWS, on_batch=on_batch,
        collect_columns=collect_columns,
    )
    row_scan = {
        "status": "verified",
        "rows_scanned": scanned,
        "event_window": {
            "start_inclusive_utc": start_7d.isoformat().replace("+00:00", "Z"),
            "end_exclusive_utc": issue_time.isoformat().replace("+00:00", "Z"),
            "rows_in_prev24h": rows_in_prev24h,
            "positive_detection_rows_in_prev7d": len(seen_ids),
            "distinct_observed_grid_ids": len(observed_grid_ids),
        },
        "grid_membership": {
            "matched_full_gold_candidate_grid_universe": True,
            "eligible_gold_grid_ids": len(eligible_grid_ids),
            "candidate_gold_grid_ids": len(candidate_grid_ids),
            "eligible_membership_for_each_detection": all(
                grid_id in eligible_grid_ids for grid_id in observed_grid_ids
            ),
            "coordinate_to_grid_assignment": "verified_from_pinned_gold_grid_index",
            "coordinate_crs": GOLD_GRID_CRS,
        },
        "manifest_snapshot_complete_claim_ignored": isinstance(snapshot_complete_claim, bool)
        and snapshot_complete_claim,
        "coverage": "not_evaluated_without_trusted_region_completeness_verifier",
        "zero_fire_inferred": False,
        "availability_after_issue_time": availability_after_issue,
        "retrieved_after_issue_time": retrieved_after_issue,
        "source_available_after_issue_time": source_available_after_issue,
        "availability_proof": "unproven_without_trusted_provider_or_clock_verifier",
    }
    return rows, columns, scanned, row_scan


def _inspect_forecast(
    forecast_vintage_id: str | None,
    issue_time: datetime,
    *,
    expected_weather_ids: set[str],
    candidate_weather_ids: set[str],
    feature_frame_collector: dict[str, dict[str, list[Any]]] | None = None,
    proof_context: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if forecast_vintage_id is None:
        return _state(
            "forecast", presence="absent", integrity="not_checked", asof="unproven",
            coverage="not_evaluated", reason_code="forecast_vintage_id_not_selected",
        )
    if (not isinstance(forecast_vintage_id, str)
            or not SAFE_ID_RE.fullmatch(forecast_vintage_id)):
        return _state(
            "forecast", presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated", reason_code="forecast_vintage_id_invalid",
        )
    archive_dir = FORECAST_ROOT / forecast_vintage_id
    manifest_path = archive_dir / "manifest.json"
    try:
        if not archive_dir.exists():
            return _state(
                "forecast", presence="absent", integrity="not_checked",
                asof="unproven", coverage="not_evaluated",
                reason_code="forecast_bundle_missing",
            )
        manifest, manifest_sha = _read_manifest(
            manifest_path, ROOT, "forecast_manifest",
        )
        if manifest.get("archive_id") != forecast_vintage_id:
            raise ValueError("forecast_manifest_identity_invalid")
        gold_reference = manifest.get("gold_reference")
        gold_reference = gold_reference if isinstance(gold_reference, dict) else {}
        forecast_gold_run_id = gold_reference.get("gold_run_id")
        if (not isinstance(forecast_gold_run_id, str)
                or not SAFE_ID_RE.fullmatch(forecast_gold_run_id)):
            raise ValueError("forecast_gold_reference_missing")
        schema_version = manifest.get("schema_version")
        status = manifest.get("status")
        if (type(schema_version) is int and schema_version == 1
                and status == "failed"):
            return _state(
                "forecast", presence="present", integrity="not_checked",
                asof="ineligible", coverage="not_evaluated",
                reason_code="forecast_source_collection_failed",
                manifest_sha256=manifest_sha, source_id=forecast_vintage_id,
            ) | {"gold_run_id": forecast_gold_run_id}
        if type(schema_version) is not int or schema_version != 2:
            raise ValueError("forecast_manifest_schema_invalid")
        if status != "complete":
            raise ValueError("forecast_manifest_not_complete")
        artifacts = manifest.get("artifacts")
        if not isinstance(artifacts, list) or not artifacts or len(artifacts) > MAX_ARTIFACTS:
            raise ValueError("forecast_artifact_inventory_invalid")
        seen: set[str] = set()
        total_bytes = 0
        normalized: dict[
            str, tuple[Path, str, int, tuple[int, int, int, int]]
        ] = {}
        for item in artifacts:
            if not isinstance(item, dict):
                raise ValueError("forecast_artifact_entry_invalid")
            relative = _relative_path(item.get("path"), "forecast_artifact")
            folded = relative.casefold()
            if folded in seen:
                raise ValueError("forecast_artifact_duplicate_path")
            seen.add(folded)
            path, digest, size, signature = _verify_artifact(
                base=archive_dir, root=ROOT, relative_name=relative,
                expected_sha256=item.get("sha256"),
                expected_bytes=item.get("bytes"), field="forecast_artifact",
            )
            total_bytes += size
            if total_bytes > MAX_TOTAL_ARTIFACT_BYTES:
                raise ValueError("forecast_total_artifacts_too_large")
            normalized[relative.casefold()] = (path, digest, size, signature)
        weather_path = normalized.get("silver/weather_hourly.parquet")
        if weather_path is None:
            raise ValueError("forecast_hourly_parquet_missing")
        weather = manifest.get("weather")
        weather = weather if isinstance(weather, dict) else {}
        try:
            source_issue = _parse_utc(manifest.get("issue_time_utc"), "forecast_issue")
        except ValueError:
            source_issue = None
        if source_issue != issue_time:
            rows, columns = _parquet_metadata(
                weather_path[0], root=ROOT, expected_signature=weather_path[3],
                required_columns=FORECAST_COLUMNS,
                field="forecast_hourly",
            )
            return _state(
                "forecast", presence="present", integrity="verified",
                asof="ineligible", coverage="not_evaluated",
                reason_code="forecast_issue_time_mismatch",
                manifest_sha256=manifest_sha, artifact_sha256=weather_path[1],
                artifact_bytes=weather_path[2], parquet_rows=rows,
                parquet_columns=columns, source_id=forecast_vintage_id,
            )
        collected_forecast_columns: dict[str, list[Any]] | None = (
            {} if feature_frame_collector is not None else None
        )
        rows, columns, rows_scanned, row_scan = _scan_forecast_rows(
            weather_path[0], expected_signature=weather_path[3],
            expected_sha256=weather_path[1],
            issue_time=issue_time, expected_weather_ids=expected_weather_ids,
            candidate_weather_ids=candidate_weather_ids,
            manifest_availability_method=weather.get("availability_method"),
            collect_columns=collected_forecast_columns,
        )
        coverage = row_scan["coverage"]["status"]
        if row_scan["available_at_after_issue_time"]:
            asof = "ineligible"
            reason = "forecast_row_available_after_issue"
        else:
            asof = "unproven"
            if coverage != "complete":
                reason = "forecast_hourly_coverage_incomplete"
            else:
                reason = "forecast_row_availability_requires_trusted_verifier"
        state = _state(
            "forecast",
            presence="present",
            integrity="verified",
            asof=asof,
            coverage=coverage,
            reason_code=reason,
            manifest_sha256=manifest_sha,
            artifact_sha256=weather_path[1],
            artifact_bytes=weather_path[2],
            parquet_rows=rows,
            parquet_data_rows_scanned=rows_scanned,
            parquet_columns=columns,
            source_id=forecast_vintage_id,
            row_scan=row_scan,
        ) | {"gold_run_id": forecast_gold_run_id}
        if (feature_frame_collector is not None
                and collected_forecast_columns is not None):
            feature_frame_collector["forecast_weather_hourly"] = (
                collected_forecast_columns
            )
        if proof_context is not None:
            proof_context["forecast"] = {
                "manifest": manifest,
                "manifest_sha256": manifest_sha,
                "artifact_relative_path": "silver/weather_hourly.parquet",
                "artifact_sha256": weather_path[1],
                "artifact_bytes": weather_path[2],
            }
        return state
    except (OSError, ValueError, TypeError) as error:
        return _state(
            "forecast", presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated",
            reason_code=str(error)[:96] or "forecast_manifest_invalid",
            parquet_data_rows_scanned=getattr(error, "rows_scanned", 0),
            row_scan={
                "status": "blocked",
                "reason_code": str(error)[:96] or "forecast_row_scan_failed",
                "rows_scanned": getattr(error, "rows_scanned", 0),
                "availability_proof": "unproven_without_trusted_provider_or_clock_verifier",
            },
            source_id=forecast_vintage_id,
        )


def _inspect_history_bundle(
    component: str,
    bundle_id: str | None,
    issue_time: datetime,
    *,
    expected_weather_ids: set[str],
    candidate_weather_ids: set[str],
    candidate_grid_ids: set[str],
    eligible_grid_ids: set[str],
    candidate_grid_index: dict[tuple[int, int], str],
    grid_definition: dict[str, float],
    feature_frame_collector: dict[str, dict[str, list[Any]]] | None = None,
    proof_context: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if component == "historical_weather":
        base_root = WEATHER_HISTORY_ROOT
        expected_columns = HISTORICAL_WEATHER_COLUMNS
        artifact_role = "normalized_hourly_weather"
    elif component == "fire_history":
        base_root = FIRE_HISTORY_ROOT
        expected_columns = FIRE_HISTORY_COLUMNS
        artifact_role = "normalized_fire_history"
    else:
        raise ValueError("source_component_unsupported")
    if bundle_id is None:
        return _state(
            component, presence="absent", integrity="not_checked", asof="unproven",
            coverage="not_evaluated", reason_code=f"{component}_bundle_id_not_selected",
        )
    if not isinstance(bundle_id, str) or not SAFE_ID_RE.fullmatch(bundle_id):
        return _state(
            component, presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated", reason_code=f"{component}_bundle_id_invalid",
        )
    bundle_dir = base_root / bundle_id
    try:
        if not bundle_dir.exists():
            return _state(
                component, presence="absent", integrity="not_checked",
                asof="unproven", coverage="not_evaluated",
                reason_code=f"{component}_bundle_missing",
            )
        manifest, manifest_sha = _read_manifest(
            bundle_dir / "manifest.json", ROOT, f"{component}_manifest",
        )
        schema_version = manifest.get("schema_version")
        if (type(schema_version) is not int or schema_version != 1
                or manifest.get("bundle_id") != bundle_id
                or manifest.get("component_kind") != component):
            raise ValueError(f"{component}_manifest_identity_or_schema_invalid")
        if manifest.get("status") not in {"complete", "incomplete"}:
            raise ValueError(f"{component}_manifest_status_invalid")
        artifacts = manifest.get("artifacts")
        if not isinstance(artifacts, list) or len(artifacts) > MAX_ARTIFACTS:
            raise ValueError(f"{component}_artifact_inventory_invalid")
        matches = [
            item for item in artifacts
            if isinstance(item, dict) and item.get("role") == artifact_role
        ]
        if len(matches) != 1:
            raise ValueError(f"{component}_required_artifact_missing_or_duplicate")
        entry = matches[0]
        if entry.get("format") != "parquet":
            raise ValueError(f"{component}_artifact_format_invalid")
        artifact_path, artifact_sha, artifact_bytes, artifact_signature = _verify_artifact(
            base=bundle_dir,
            root=ROOT,
            relative_name=entry.get("path"),
            expected_sha256=entry.get("sha256"),
            expected_bytes=entry.get("bytes"),
            field=f"{component}_artifact",
        )
        rows, columns = _parquet_metadata(
            artifact_path, root=ROOT, expected_signature=artifact_signature,
            required_columns=expected_columns,
            field=f"{component}_parquet",
        )
        declared_rows = entry.get("row_count")
        if (isinstance(declared_rows, bool) or not isinstance(declared_rows, int)
                or declared_rows != rows):
            raise ValueError(f"{component}_row_count_mismatch")
        availability = manifest.get("availability")
        coverage_data = manifest.get("coverage")
        if not isinstance(availability, dict) or not isinstance(coverage_data, dict):
            raise ValueError(f"{component}_evidence_sections_missing")
        required_availability_fields = {
            "availability_method", "source_available_at_utc", "retrieved_at_utc",
            "available_at_utc", "attestation_path", "attestation_sha256",
        }
        if not required_availability_fields.issubset(availability):
            raise ValueError(f"{component}_availability_evidence_fields_missing")
        method = availability.get("availability_method")
        source_available_raw = availability.get("source_available_at_utc")
        if method == "verified_provider_publication":
            source_available = _parse_utc(
                source_available_raw, f"{component}_source_available_at",
            )
        elif method == "contemporaneous_capture_with_attested_utc_clock":
            if source_available_raw is not None:
                raise ValueError(
                    f"{component}_source_available_must_be_null_for_capture"
                )
            source_available = None
        else:
            source_available = (
                None if source_available_raw is None else _parse_utc(
                    source_available_raw, f"{component}_source_available_at",
                )
            )
        retrieved_at = _parse_utc(
            availability.get("retrieved_at_utc"), f"{component}_retrieved_at",
        )
        available_at = _parse_utc(
            availability.get("available_at_utc"), f"{component}_available_at",
        )
        _verify_attestation_file(
            base=bundle_dir,
            relative_name=availability.get("attestation_path"),
            expected_sha256=availability.get("attestation_sha256"),
            field=f"{component}_availability_attestation",
        )
        coverage_status = coverage_data.get("status")
        if coverage_status not in {"complete", "incomplete"}:
            raise ValueError(f"{component}_coverage_status_invalid")
        if manifest.get("status") != coverage_status:
            raise ValueError(f"{component}_coverage_claim_mismatch")
        coverage_start = _parse_utc(
            coverage_data.get("coverage_start_utc"),
            f"{component}_coverage_start",
        )
        coverage_end = _parse_utc(
            coverage_data.get("coverage_end_exclusive_utc"),
            f"{component}_coverage_end",
        )
        if coverage_start > coverage_end:
            raise ValueError(f"{component}_coverage_interval_invalid")
        if component == "historical_weather" and coverage_status == "complete":
            if (coverage_start > issue_time - timedelta(days=7)
                    or coverage_end < issue_time):
                raise ValueError(f"{component}_coverage_claim_mismatch")
        if component == "fire_history":
            snapshot_complete = coverage_data.get(
                "snapshot_complete_for_region_and_window"
            )
            if (not isinstance(snapshot_complete, bool)
                    or snapshot_complete != (coverage_status == "complete")
                    or (snapshot_complete and (
                        coverage_start > issue_time - timedelta(days=7)
                        or coverage_end < issue_time
                    ))):
                raise ValueError(f"{component}_coverage_claim_mismatch")
        if method == "verified_provider_publication":
            if available_at != source_available:
                raise ValueError(f"{component}_publication_time_mismatch")
            if available_at > issue_time:
                if component == "historical_weather":
                    # The bundle-level timestamp may include rows for Gold
                    # weather IDs that cannot contribute to this feature set.
                    # Gate the actual eligible-ID rows below instead.
                    asof = "unproven"
                    reason = "historical_weather_bundle_time_not_contributor_scoped"
                else:
                    asof = "ineligible"
                    reason = f"{component}_publication_after_issue"
            else:
                asof = "unproven"
                reason = f"{component}_trusted_publication_verifier_missing"
        elif method == "contemporaneous_capture_with_attested_utc_clock":
            if available_at != retrieved_at:
                raise ValueError(f"{component}_capture_time_mismatch")
            if retrieved_at > issue_time:
                if component == "historical_weather":
                    asof = "unproven"
                    reason = "historical_weather_bundle_time_not_contributor_scoped"
                else:
                    asof = "ineligible"
                    reason = f"{component}_captured_after_issue"
            else:
                asof = "unproven"
                reason = f"{component}_trusted_clock_verifier_missing"
        elif available_at > issue_time:
            asof = "ineligible"
            reason = f"{component}_available_after_issue"
        else:
            asof = "unproven"
            reason = f"{component}_availability_method_unsupported"
        collected_component_columns: dict[str, list[Any]] | None = (
            {} if feature_frame_collector is not None else None
        )
        if component == "historical_weather":
            rows, columns, rows_scanned, row_scan = _scan_historical_weather_rows(
                artifact_path, expected_signature=artifact_signature,
                expected_sha256=artifact_sha,
                issue_time=issue_time, expected_weather_ids=expected_weather_ids,
                candidate_weather_ids=candidate_weather_ids,
                manifest_availability_method=method,
                collect_columns=collected_component_columns,
            )
            coverage = row_scan["coverage"]["status"]
            if row_scan["availability_after_issue_time"]:
                asof = "ineligible"
                reason = "historical_weather_row_available_after_issue"
            elif coverage != "complete":
                reason = "historical_weather_hourly_coverage_incomplete"
        else:
            rows, columns, rows_scanned, row_scan = _scan_fire_history_rows(
                artifact_path, expected_signature=artifact_signature,
                expected_sha256=artifact_sha,
                issue_time=issue_time, candidate_grid_ids=candidate_grid_ids,
                eligible_grid_ids=eligible_grid_ids,
                candidate_grid_index=candidate_grid_index,
                grid_origin_x_m=grid_definition.get("origin_x_m", math.nan),
                grid_origin_y_m=grid_definition.get("origin_y_m", math.nan),
                grid_size_m=grid_definition.get("size_m", math.nan),
                manifest_availability_method=method,
                snapshot_complete_claim=coverage_data.get(
                    "snapshot_complete_for_region_and_window"
                ),
                collect_columns=collected_component_columns,
            )
            coverage = "not_evaluated"
            if row_scan["availability_after_issue_time"]:
                asof = "ineligible"
                reason = "fire_history_row_available_after_issue"
        state = _state(
            component,
            presence="present",
            integrity="verified",
            asof=asof,
            # Fire completeness is not derivable from positive detections;
            # weather coverage comes from these row-level counts.
            coverage=coverage,
            reason_code=reason,
            manifest_sha256=manifest_sha,
            artifact_sha256=artifact_sha,
            artifact_bytes=artifact_bytes,
            parquet_rows=rows,
            parquet_data_rows_scanned=rows_scanned,
            parquet_columns=columns,
            source_id=bundle_id,
            row_scan=row_scan,
        )
        if (feature_frame_collector is not None
                and collected_component_columns is not None):
            feature_frame_collector[
                "observed_weather_hourly" if component == "historical_weather"
                else "fire_history_detections"
            ] = collected_component_columns
        if proof_context is not None:
            proof_context[component] = {
                "manifest": manifest,
                "manifest_sha256": manifest_sha,
                "artifact_relative_path": entry.get("path"),
                "artifact_sha256": artifact_sha,
                "artifact_bytes": artifact_bytes,
            }
        return state
    except (OSError, ValueError, TypeError) as error:
        return _state(
            component, presence="present", integrity="invalid", asof="unproven",
            coverage="not_evaluated",
            reason_code=str(error)[:96] or f"{component}_manifest_invalid",
            parquet_data_rows_scanned=getattr(error, "rows_scanned", 0),
            row_scan={
                "status": "blocked",
                "reason_code": str(error)[:96] or f"{component}_row_scan_failed",
                "rows_scanned": getattr(error, "rows_scanned", 0),
                **({
                    "coordinate_to_grid_assignment": "not_verified_gold_geometry_unavailable",
                    "zero_fire_inferred": False,
                } if component == "fire_history" else {}),
            },
            source_id=bundle_id,
        )


def _create_source_verification_plan(
    *,
    issue_time_utc: str,
    gold_run_id: str | None = None,
    forecast_vintage_id: str | None = None,
    historical_weather_bundle_id: str | None = None,
    fire_history_bundle_id: str | None = None,
    feature_frame_collector: dict[str, dict[str, list[Any]]] | None = None,
    proof_context: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Verify explicit local pins with bounded reads; do not build or write features."""
    try:
        issue_time_utc = contracts.canonical_combined_issue_time(issue_time_utc)
        issue_time = _parse_utc(issue_time_utc, "issue_time")
    except ValueError as error:
        return {
            "schema_version": 1,
            "command": "combined-v2-source-plan",
            "status": "invalid",
            "issue_time_utc": None,
            "components": {},
            "blockers": [str(error)],
            "execution": {
                "network_requests_performed": False,
                "provider_requests_performed": False,
                "parquet_data_rows_read": False,
                "parquet_rows_scanned": 0,
                "parquet_metadata_read": False,
                "feature_rows_built": False,
                "operational_writes_performed": False,
            },
        }
    gold = _inspect_gold(
        gold_run_id, issue_time,
        feature_frame_collector=feature_frame_collector,
        proof_context=proof_context,
    )
    eligible_cells = gold.pop("_eligible_cells", [])
    candidate_grid_ids = set(gold.pop("_candidate_grid_ids", []))
    candidate_weather_ids = set(gold.pop("_candidate_weather_grid_ids", []))
    candidate_grid_index = gold.pop("_candidate_grid_index", {})
    grid_definition = gold.pop("_grid_definition", {})
    eligible_grid_ids = {
        cell["grid_id"] for cell in eligible_cells
        if isinstance(cell, dict) and isinstance(cell.get("grid_id"), str)
    }
    expected_weather_ids = {
        cell["weather_grid_id"] for cell in eligible_cells
        if isinstance(cell, dict) and isinstance(cell.get("weather_grid_id"), str)
    }
    components = {
        "gold": gold,
        "forecast": _inspect_forecast(
            forecast_vintage_id, issue_time,
            expected_weather_ids=expected_weather_ids,
            candidate_weather_ids=candidate_weather_ids,
            feature_frame_collector=feature_frame_collector,
            proof_context=proof_context,
        ),
        "historical_weather": _inspect_history_bundle(
            "historical_weather", historical_weather_bundle_id, issue_time,
            expected_weather_ids=expected_weather_ids,
            candidate_weather_ids=candidate_weather_ids,
            candidate_grid_ids=candidate_grid_ids,
            eligible_grid_ids=eligible_grid_ids,
            candidate_grid_index=candidate_grid_index,
            grid_definition=grid_definition,
            feature_frame_collector=feature_frame_collector,
            proof_context=proof_context,
        ),
        "fire_history": _inspect_history_bundle(
            "fire_history", fire_history_bundle_id, issue_time,
            expected_weather_ids=expected_weather_ids,
            candidate_weather_ids=candidate_weather_ids,
            candidate_grid_ids=candidate_grid_ids,
            eligible_grid_ids=eligible_grid_ids,
            candidate_grid_index=candidate_grid_index,
            grid_definition=grid_definition,
            feature_frame_collector=feature_frame_collector,
            proof_context=proof_context,
        ),
    }
    forecast_gold_id = components["forecast"].get("gold_run_id")
    if forecast_gold_id is not None:
        if gold_run_id is None:
            components["forecast"]["gold_lineage_match"] = "unverified"
        elif forecast_gold_id == gold_run_id:
            components["forecast"]["gold_lineage_match"] = "matched"
        else:
            components["forecast"]["gold_lineage_match"] = "mismatch"
    lineage_blockers = (
        ["forecast:gold_run_id_not_pinned"]
        if forecast_gold_id is not None and gold_run_id is None else
        ["forecast:gold_run_id_mismatch"]
        if forecast_gold_id is not None and forecast_gold_id != gold_run_id else
        []
    )
    blockers = [
        f"{name}:{item['reason_code']}"
        for name, item in components.items()
        if not item["feature_input_ready"]
    ] + lineage_blockers
    return {
        "schema_version": 1,
        "command": "combined-v2-source-plan",
        "status": "ready_for_feature_transform" if not blockers else "blocked",
        "contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
        "contract_sha256": contracts.COMBINED_FEATURE_CONTRACT_SHA256,
        "issue_time_utc": issue_time.isoformat().replace("+00:00", "Z"),
        "components": components,
        "blockers": blockers,
        "feature_transform_invoked": False,
        "feature_rows_built": False,
        "training_ready": False,
        "labels_attached": False,
        "execution": {
            "network_requests_performed": False,
            "provider_requests_performed": False,
            "parquet_data_rows_read": any(
                item.get("parquet_data_rows_scanned", 0) > 0
                for item in components.values()
            ),
            "parquet_rows_scanned": sum(
                item.get("parquet_data_rows_scanned", 0)
                for item in components.values()
            ),
            "parquet_metadata_read": any(
                item.get("parquet_columns") is not None
                for item in components.values()
            ),
            "bounded_read_only_source_verifier": True,
            "feature_rows_built": False,
            "operational_writes_performed": False,
        },
    }


def create_source_verification_plan(
    *,
    issue_time_utc: str,
    gold_run_id: str | None = None,
    forecast_vintage_id: str | None = None,
    historical_weather_bundle_id: str | None = None,
    fire_history_bundle_id: str | None = None,
) -> dict[str, Any]:
    """Verify explicit local pins with bounded reads; never builds features."""
    return _create_source_verification_plan(
        issue_time_utc=issue_time_utc,
        gold_run_id=gold_run_id,
        forecast_vintage_id=forecast_vintage_id,
        historical_weather_bundle_id=historical_weather_bundle_id,
        fire_history_bundle_id=fire_history_bundle_id,
    )


def verify_and_collect_feature_inputs(
    *,
    issue_time_utc: str,
    gold_run_id: str | None = None,
    forecast_vintage_id: str | None = None,
    historical_weather_bundle_id: str | None = None,
    fire_history_bundle_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, dict[str, list[Any]]], dict[str, dict[str, Any]]]:
    """Verify pinned sources and collect only required rows from the same scans.

    The caller must discard collected rows unless the returned plan and a
    separately trusted availability verifier both approve every component.
    This function does not promote manifest claims to trusted as-of evidence.
    """
    feature_frames: dict[str, dict[str, list[Any]]] = {}
    proof_context: dict[str, dict[str, Any]] = {}
    plan = _create_source_verification_plan(
        issue_time_utc=issue_time_utc,
        gold_run_id=gold_run_id,
        forecast_vintage_id=forecast_vintage_id,
        historical_weather_bundle_id=historical_weather_bundle_id,
        fire_history_bundle_id=fire_history_bundle_id,
        feature_frame_collector=feature_frames,
        proof_context=proof_context,
    )
    return plan, feature_frames, proof_context
