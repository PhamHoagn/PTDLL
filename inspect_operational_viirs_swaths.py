"""Offline inspection of pinned VIIRS fire/geolocation swaths.

The inspector reports raw per-cell fire-mask and algorithm-QA value counts only.
It does not infer observation opportunity, assign labels, train, or contact a
provider. The default run prints a read-only report; ``--execute`` only writes
that same report beneath ``data/wildfire_refresh`` on the project drive.

NASA product references:
* VJ114/VJ214 are 750 m VIIRS Level-2 swaths; NASA describes the fire-mask
  layer and the companion VJ103MODLL/VJ203MODLL geolocation products here:
  https://data.nasa.gov/dataset/viirs-jpss1-moderate-resolution-terrain-corrected-geolocation-6-min-l1-swath-750m-light-v0-07580
  https://data.nasa.gov/dataset/viirs-jpss2-thermal-anomalies-fire-6-min-l2-swath-750m-v002
* The NASA LAADS VNP14 750 m specification documents the 2-D ``fire mask``
  (classes 0–9) and UINT32 ``algorithm QA`` SDS names/types used by the VJ114
  product family. Values are counted as stored; QA bits are not interpreted:
  https://ladsweb.modaps.eosdis.nasa.gov/filespec/VIIRS/1/VNP14
* NASA's VIIRS geolocation guide describes per-pixel latitude/longitude fields:
  https://ladsweb.modaps.eosdis.nasa.gov/api/v2/content/archives/Document%20Archive/Science%20Data%20Product%20Documentation/NASAVIIRSL1BUGAug2019.pdf
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import uuid
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import numpy as np
import pandas as pd
import rasterio
from pyproj import Transformer
from rasterio.windows import Window

import archive_operational_outcomes as outcome_archive
import archive_operational_viirs_swaths as viirs_archive
import wildfire_risk_gold as gold


UTC = timezone.utc
ROOT = Path(__file__).resolve().parent
INSPECTION_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_viirs_inspections"
CHUNK_ROWS = 256
MAX_GRID_ROWS = 100_000
MAX_GRANULE_PAIRS = 2_000
MAX_PER_CELL_OUTPUT_RECORDS = 500_000
MAX_REPORT_BYTES = 128 * 1024 * 1024
EXPECTED_FIRE_TO_GEO = {
    "VJ114": "VJ103MODLL",
    "VJ214": "VJ203MODLL",
}
# Pin one collection for each product so a manifest cannot self-consistently
# pair a different CMR/granule version and silently change the inspected source.
PINNED_COLLECTION_VERSIONS = {
    "VJ114": "002",
    "VJ214": "002",
    "VJ103MODLL": "021",
    "VJ203MODLL": "021",
}
PLATFORM_ALIASES = {
    "NOAA-20": {"NOAA20", "JPSS1"},
    "NOAA-21": {"NOAA21", "JPSS2"},
}
GRID_KEY_DTYPE = np.dtype([("ix", np.int64), ("iy", np.int64)])


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _confined_path(root: Path, relative: Any, error_code: str) -> Path:
    if not isinstance(relative, str) or not relative or "\\" in relative:
        raise ValueError(error_code)
    base = root.resolve(strict=True)
    candidate = (ROOT / relative).resolve(strict=True)
    if not candidate.is_relative_to(base) or candidate == base:
        raise ValueError(error_code)
    return candidate


def _verify_plan_pin(stored_plan: Any, current_plan: dict[str, Any]) -> None:
    if (not isinstance(stored_plan, dict)
            or current_plan.get("blockers")
            or current_plan.get("executable_source_archive") is not True
            or stored_plan != current_plan):
        raise ValueError("viirs_inspection_source_plan_pin_mismatch")


def _load_snapshot(run_id: str) -> tuple[Path, dict[str, Any], dict[str, Any]]:
    safe_id = outcome_archive._safe_id(run_id, "run_id")
    archive_root = viirs_archive._confined_archive_root()
    run_candidate = archive_root / safe_id
    manifest_candidate = run_candidate / "manifest.json"
    run_dir = run_candidate.resolve(strict=True)
    manifest_path = manifest_candidate.resolve(strict=True)
    if (run_candidate.is_symlink() or manifest_candidate.is_symlink()
            or not run_dir.is_relative_to(archive_root)
            or run_dir == archive_root or not manifest_path.is_relative_to(run_dir)
            or manifest_path.stat().st_size > 32 * 1024 * 1024):
        raise ValueError("viirs_inspection_snapshot_path_invalid")
    manifest = outcome_archive._read_json(
        manifest_path, "viirs_inspection_manifest_invalid"
    )
    if manifest.get("run_id") != safe_id:
        raise ValueError("viirs_inspection_run_id_mismatch")
    stored_plan = manifest.get("source_plan")
    if not isinstance(stored_plan, dict):
        raise ValueError("viirs_inspection_source_plan_missing")
    archive_id = stored_plan.get("archive_id")
    if not isinstance(archive_id, str) or not archive_id:
        raise ValueError("viirs_inspection_source_archive_id_missing")
    current_plan = viirs_archive.create_plan(archive_id)
    _verify_plan_pin(stored_plan, current_plan)
    source_sha = current_plan.get("source_archive_manifest_sha256")
    if not isinstance(source_sha, str) or re.fullmatch(r"[0-9a-f]{64}", source_sha) is None:
        raise ValueError("viirs_inspection_source_manifest_hash_invalid")
    snapshot_validation = viirs_archive.validate_existing_snapshot(safe_id, source_sha)
    if (snapshot_validation.get("status") != "complete"
            or snapshot_validation.get("raw_artifacts_verified") is not True):
        raise ValueError("viirs_inspection_requires_complete_verified_raw_snapshot")
    if snapshot_validation.get("raw_artifact_bytes_verified", 0) > 10 * 1024**3:
        raise ValueError("viirs_inspection_raw_snapshot_size_limit_exceeded")
    return run_dir, manifest, current_plan


def _verify_gold_pins(plan: dict[str, Any]) -> tuple[Path, dict[tuple[int, int], str]]:
    gold_root = (ROOT / "data" / "wildfire_risk").resolve(strict=True)
    manifest_path = _confined_path(gold_root, plan.get("gold_manifest_path"),
                                   "viirs_inspection_gold_manifest_path_invalid")
    grid_path = _confined_path(gold_root, plan.get("gold_grid_path"),
                               "viirs_inspection_gold_grid_path_invalid")
    manifest_sha = plan.get("gold_manifest_sha256")
    grid_sha = plan.get("gold_grid_sha256")
    if (not isinstance(manifest_sha, str) or not isinstance(grid_sha, str)
            or _sha256_file(manifest_path) != manifest_sha
            or _sha256_file(grid_path) != grid_sha):
        raise ValueError("viirs_inspection_gold_pin_mismatch")
    manifest = outcome_archive._read_json(manifest_path, "viirs_inspection_gold_manifest_invalid")
    if (manifest.get("status") != "complete"
            or manifest.get("run_id") != plan.get("gold_run_id")
            or manifest.get("grid", {}).get("grid_version") != "tay_nguyen_5km_epsg6933_v1"):
        raise ValueError("viirs_inspection_gold_grid_identity_mismatch")
    frame = pd.read_parquet(grid_path, columns=[
        "grid_id", "ix", "iy", "forest_fraction",
    ])
    lookup = _forest_eligible_grid_lookup(frame)
    return grid_path, lookup


def _forest_eligible_grid_lookup(frame: pd.DataFrame) -> dict[tuple[int, int], str]:
    """Limit counts to contract-eligible forest cells; reject invalid fractions."""
    if (frame.empty or len(frame) > MAX_GRID_ROWS
            or frame[["grid_id", "ix", "iy"]].isna().any().any()
            or frame["grid_id"].duplicated().any()
            or frame.duplicated(["ix", "iy"]).any()):
        raise ValueError("viirs_inspection_gold_grid_schema_invalid")
    raw_forest = frame["forest_fraction"]
    forest = pd.to_numeric(raw_forest, errors="coerce")
    nonnull = raw_forest.notna()
    if (forest[nonnull].isna().any()
            or not np.isfinite(forest[nonnull].to_numpy(dtype=np.float64)).all()
            or (forest[nonnull] < 0.0).any() or (forest[nonnull] > 1.0).any()):
        raise ValueError("viirs_inspection_forest_fraction_invalid")
    eligible = frame.loc[forest >= gold.FOREST_THRESHOLD]
    if eligible.empty:
        raise ValueError("viirs_inspection_no_forest_eligible_grid_cells")
    lookup: dict[tuple[int, int], str] = {}
    for row in eligible.itertuples(index=False):
        if (not isinstance(row.grid_id, str) or not row.grid_id
                or isinstance(row.ix, bool) or isinstance(row.iy, bool)
                or not isinstance(row.ix, (int, np.integer))
                or not isinstance(row.iy, (int, np.integer))):
            raise ValueError("viirs_inspection_gold_grid_cell_invalid")
        lookup[(int(row.ix), int(row.iy))] = row.grid_id
    return lookup


def _validate_product_pairs(
    product_queries: Any, inventory: Any,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    if not isinstance(product_queries, list) or not isinstance(inventory, list):
        raise ValueError("viirs_inspection_inventory_invalid")
    products = {item["short_name"]: item for item in viirs_archive.PRODUCTS}
    query_by_name: dict[str, dict[str, Any]] = {}
    for query in product_queries:
        if not isinstance(query, dict):
            raise ValueError("viirs_inspection_query_invalid")
        name = query.get("short_name")
        if name not in products or name in query_by_name:
            raise ValueError("viirs_inspection_query_product_mismatch")
        product = products[name]
        version = query.get("collection_version")
        count = query.get("returned_count")
        if (query.get("expected_platform") != product["platform"]
                or query.get("role") != product["role"]
                or query.get("inventory_complete") is not True
                or not isinstance(count, int) or isinstance(count, bool) or count < 0
                or (count > 0 and (not isinstance(version, str) or not version.strip()))
                or (version is not None and (
                    not isinstance(version, str) or not version.strip()
                    or version != PINNED_COLLECTION_VERSIONS[name]
                ))):
            raise ValueError("viirs_inspection_query_identity_mismatch")
        query_by_name[name] = query
    if set(query_by_name) != set(products):
        raise ValueError("viirs_inspection_query_set_incomplete")

    by_product: dict[str, list[dict[str, Any]]] = {name: [] for name in products}
    seen_concepts: set[str] = set()
    counts = Counter()
    for record in inventory:
        if not isinstance(record, dict):
            raise ValueError("viirs_inspection_inventory_record_invalid")
        name = record.get("product_short_name")
        if name not in products:
            raise ValueError("viirs_inspection_inventory_product_unknown")
        product = products[name]
        query = query_by_name[name]
        concept = record.get("concept_id")
        version = record.get("collection_version")
        expected_platform = record.get("expected_platform")
        platforms = record.get("platforms_from_cmr")
        if (not isinstance(concept, str) or not concept or concept in seen_concepts
                or record.get("role") != product["role"]
                or expected_platform != product["platform"]
                or not isinstance(version, str)
                or version != PINNED_COLLECTION_VERSIONS[name]
                or version != query.get("collection_version")
                or not isinstance(platforms, list) or not platforms
                or any(not isinstance(value, str) for value in platforms)):
            raise ValueError("viirs_inspection_inventory_identity_mismatch")
        aliases = PLATFORM_ALIASES[product["platform"]]
        normalized_platforms = {
            re.sub(r"[^A-Z0-9]", "", value.upper()) for value in platforms
        }
        if not normalized_platforms.intersection(aliases):
            raise ValueError("viirs_inspection_inventory_platform_mismatch")
        beginning = viirs_archive._parse_inventory_time(record.get("beginning_utc"))
        ending = viirs_archive._parse_inventory_time(record.get("ending_utc"))
        if ending <= beginning:
            raise ValueError("viirs_inspection_inventory_time_invalid")
        granule_ur = record.get("granule_ur")
        filename_pattern = (
            rf"(?:^|/){re.escape(name)}\.A(?P<year>\d{{4}})(?P<doy>\d{{3}})\."
            rf"(?P<hhmm>\d{{4}})\.(?P<version>\d{{3}})\."
        )
        filename_match = (re.search(filename_pattern, granule_ur)
                          if isinstance(granule_ur, str) else None)
        if filename_match is None:
            raise ValueError("viirs_inspection_granule_ur_acquisition_missing")
        try:
            name_acquisition = datetime.strptime(
                filename_match.group("year") + filename_match.group("doy")
                + filename_match.group("hhmm"), "%Y%j%H%M",
            ).replace(tzinfo=UTC)
        except ValueError as error:
            raise ValueError("viirs_inspection_granule_ur_acquisition_invalid") from error
        if (filename_match.group("version") != version
                or name_acquisition != beginning.replace(second=0, microsecond=0)):
            raise ValueError("viirs_inspection_granule_ur_version_or_time_mismatch")
        normalized = dict(record)
        normalized["_beginning"] = beginning
        normalized["_ending"] = ending
        by_product[name].append(normalized)
        seen_concepts.add(concept)
        counts[name] += 1

    for name, query in query_by_name.items():
        if query.get("returned_count") != counts[name]:
            raise ValueError("viirs_inspection_inventory_query_count_mismatch")

    pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for fire_name, geo_name in EXPECTED_FIRE_TO_GEO.items():
        def keyed(records: list[dict[str, Any]]) -> dict[tuple[Any, ...], list[dict[str, Any]]]:
            result: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            for record in records:
                key = (
                    record["expected_platform"], record["_beginning"], record["_ending"],
                )
                result[key].append(record)
            return result

        fire_by_key = keyed(by_product[fire_name])
        geo_by_key = keyed(by_product[geo_name])
        if set(fire_by_key) != set(geo_by_key):
            raise ValueError("viirs_inspection_fire_geo_acquisition_pair_missing")
        for key in sorted(fire_by_key, key=lambda value: (value[0], value[1], value[2])):
            fires = fire_by_key[key]
            geos = geo_by_key[key]
            if len(fires) != 1 or len(geos) != 1:
                raise ValueError("viirs_inspection_fire_geo_pair_ambiguous")
            pairs.append((fires[0], geos[0]))
    if len(pairs) > MAX_GRANULE_PAIRS:
        raise ValueError("viirs_inspection_granule_pair_limit_exceeded")
    return pairs


def _verify_artifact_file(path: Path, expected_bytes: Any, expected_sha256: Any) -> str:
    if (path.is_symlink() or not path.is_file()
            or not isinstance(expected_bytes, int) or isinstance(expected_bytes, bool)
            or expected_bytes <= 0 or path.stat().st_size != expected_bytes
            or not isinstance(expected_sha256, str)
            or re.fullmatch(r"[a-fA-F0-9]{64}", expected_sha256) is None):
        raise ValueError("viirs_inspection_artifact_record_invalid")
    digest = _sha256_file(path)
    if digest.casefold() != expected_sha256.casefold():
        raise ValueError("viirs_inspection_artifact_hash_mismatch")
    return digest


def _artifact_paths(run_dir: Path, manifest: dict[str, Any]) -> dict[str, tuple[Path, str]]:
    inventory = manifest.get("inventory")
    artifacts = manifest.get("artifacts")
    if not isinstance(inventory, list) or not isinstance(artifacts, list):
        raise ValueError("viirs_inspection_artifact_manifest_invalid")
    records = {item["concept_id"]: item for item in inventory if isinstance(item, dict)}
    raw_root = (run_dir / "raw").resolve(strict=True)
    if raw_root.is_symlink() or not raw_root.is_relative_to(run_dir.resolve()):
        raise ValueError("viirs_inspection_raw_root_invalid")
    result: dict[str, tuple[Path, str]] = {}
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise ValueError("viirs_inspection_artifact_invalid")
        concept = artifact.get("concept_id")
        record = records.get(concept) if isinstance(concept, str) else None
        relative = artifact.get("path")
        if (record is None or concept in result
                or artifact.get("product_short_name") != record.get("product_short_name")
                or not isinstance(relative, str) or not relative.startswith("raw/")
                or "\\" in relative or re.fullmatch(r"raw/[A-Za-z0-9_.-]{1,200}", relative) is None):
            raise ValueError("viirs_inspection_artifact_inventory_mismatch")
        candidate = run_dir / relative
        path = candidate.resolve(strict=True)
        if (candidate.is_symlink() or path == raw_root or not path.is_relative_to(raw_root)):
            raise ValueError("viirs_inspection_artifact_path_invalid")
        digest = _verify_artifact_file(path, artifact.get("bytes"), artifact.get("sha256"))
        result[concept] = (path, digest)
    if set(result) != set(records):
        raise ValueError("viirs_inspection_artifact_set_incomplete")
    return result


def _normalized_leaf(subdataset: str) -> str:
    text = unquote(subdataset).strip().strip('"').rstrip("/\\")
    leaf = re.split(r"[/\\:]", text)[-1]
    return re.sub(r"[^a-z0-9]", "", leaf.casefold())


def _select_subdataset(subdatasets: list[str], field: str) -> str:
    aliases = {
        "fire_mask": {"firemask"},
        "algorithm_qa": {"algorithmqa"},
        "latitude": {"latitude"},
        "longitude": {"longitude"},
    }
    if field not in aliases:
        raise ValueError("viirs_inspection_field_unknown")
    matches = [item for item in subdatasets if _normalized_leaf(item) in aliases[field]]
    if len(matches) != 1:
        raise ValueError(f"viirs_inspection_subdataset_missing_or_ambiguous:{field}")
    return matches[0]


def _open_sds(stack: ExitStack, path: Path, field: str):
    container = stack.enter_context(rasterio.open(path))
    if container.driver not in {"HDF5", "netCDF"}:
        raise ValueError("viirs_inspection_unexpected_raster_driver")
    subdataset = _select_subdataset(list(container.subdatasets), field)
    dataset = stack.enter_context(rasterio.open(subdataset))
    if dataset.count != 1 or dataset.width <= 0 or dataset.height <= 0:
        raise ValueError(f"viirs_inspection_sds_shape_invalid:{field}")
    return dataset


def _grid_structured(keys: list[tuple[int, int]]) -> np.ndarray:
    result = np.empty(len(keys), dtype=GRID_KEY_DTYPE)
    if keys:
        result["ix"] = [key[0] for key in keys]
        result["iy"] = [key[1] for key in keys]
    return result


def _aggregate_arrays(
    fire_mask: np.ndarray,
    algorithm_qa: np.ndarray,
    latitude: np.ndarray,
    longitude: np.ndarray,
    grid_lookup: dict[tuple[int, int], str],
    transformer: Any,
) -> dict[str, dict[str, Counter]]:
    """Count raw class/QA codes for mapped pixels; never infer opportunity."""
    arrays = [np.asarray(item) for item in (fire_mask, algorithm_qa, latitude, longitude)]
    if any(item.ndim != 2 for item in arrays) or len({item.shape for item in arrays}) != 1:
        raise ValueError("viirs_inspection_pixel_arrays_shape_mismatch")
    fire, qa, lat, lon = arrays
    if (fire.dtype != np.dtype("uint8") or qa.dtype != np.dtype("uint32")
            or lat.dtype != np.dtype("float32") or lon.dtype != np.dtype("float32")):
        if qa.dtype != np.dtype("uint32"):
            raise ValueError("viirs_inspection_algorithm_qa_dtype_unsupported")
        if fire.dtype != np.dtype("uint8"):
            raise ValueError("viirs_inspection_fire_mask_dtype_unsupported")
        if (lat.dtype != np.dtype("float32")
                or lon.dtype != np.dtype("float32")):
            raise ValueError("viirs_inspection_geolocation_dtype_unsupported")
        raise ValueError("viirs_inspection_pixel_array_dtype_invalid")
    if fire.size and (int(fire.min()) < 0 or int(fire.max()) > 9):
        raise ValueError("viirs_inspection_fire_mask_value_out_of_range")
    if qa.size and int(qa.min()) < 0:
        raise ValueError("viirs_inspection_algorithm_qa_value_invalid")
    if not grid_lookup:
        return {}

    valid_geo = (np.isfinite(lat) & np.isfinite(lon)
                 & (lat >= -90.0) & (lat <= 90.0)
                 & (lon >= -180.0) & (lon <= 180.0))
    if not valid_geo.any():
        return {}
    x, y = transformer.transform(lon[valid_geo], lat[valid_geo], errcheck=False)
    finite_xy = np.isfinite(x) & np.isfinite(y)
    if not finite_xy.any():
        return {}
    valid_rows, valid_cols = np.nonzero(valid_geo)
    rows = valid_rows[finite_xy]
    cols = valid_cols[finite_xy]
    ix = np.floor((np.asarray(x)[finite_xy] - gold.GRID_ORIGIN_X_M)
                  / gold.GRID_SIZE_M).astype(np.int64)
    iy = np.floor((np.asarray(y)[finite_xy] - gold.GRID_ORIGIN_Y_M)
                  / gold.GRID_SIZE_M).astype(np.int64)

    ordered_keys = sorted(grid_lookup)
    structured_grid = _grid_structured(ordered_keys)
    pixel_keys = np.empty(len(ix), dtype=GRID_KEY_DTYPE)
    pixel_keys["ix"] = ix
    pixel_keys["iy"] = iy
    positions = np.searchsorted(structured_grid, pixel_keys)
    in_bounds = positions < len(structured_grid)
    matched = np.zeros(len(positions), dtype=bool)
    matched[in_bounds] = structured_grid[positions[in_bounds]] == pixel_keys[in_bounds]
    if not matched.any():
        return {}

    positions = positions[matched]
    grid_ids = np.asarray([grid_lookup[key] for key in ordered_keys], dtype=object)
    selected_fire = fire[rows[matched], cols[matched]].astype(np.uint64, copy=False)
    selected_qa = qa[rows[matched], cols[matched]].astype(np.uint64, copy=False)
    combined = np.empty(len(positions), dtype=[("cell", np.int64),
                                                ("class", np.uint64),
                                                ("qa", np.uint64)])
    combined["cell"] = positions
    combined["class"] = selected_fire
    combined["qa"] = selected_qa
    unique, counts = np.unique(combined, return_counts=True)
    result: dict[str, dict[str, Counter]] = {}
    for item, count in zip(unique, counts, strict=True):
        grid_id = str(grid_ids[int(item["cell"])])
        fire_value, qa_value = int(item["class"]), int(item["qa"])
        bucket = result.setdefault(grid_id, {
            "fire_mask_class_counts": Counter(),
            "algorithm_qa_raw_counts": Counter(),
            "fire_mask_x_algorithm_qa_counts": Counter(),
        })
        bucket["fire_mask_class_counts"][str(fire_value)] += int(count)
        bucket["algorithm_qa_raw_counts"][str(qa_value)] += int(count)
        bucket["fire_mask_x_algorithm_qa_counts"][f"{fire_value}:{qa_value}"] += int(count)
    return result


def _merge_counts(target: dict[str, dict[str, Counter]],
                  source: dict[str, dict[str, Counter]]) -> None:
    for grid_id, values in source.items():
        bucket = target.setdefault(grid_id, {
            "fire_mask_class_counts": Counter(),
            "algorithm_qa_raw_counts": Counter(),
            "fire_mask_x_algorithm_qa_counts": Counter(),
        })
        for name, counts in values.items():
            bucket[name].update(counts)


def _inspect_pair(
    fire_record: dict[str, Any], geo_record: dict[str, Any],
    artifact_paths: dict[str, tuple[Path, str]],
    grid_lookup: dict[tuple[int, int], str],
    transformer: Any,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    fire_path, fire_sha = artifact_paths[fire_record["concept_id"]]
    geo_path, geo_sha = artifact_paths[geo_record["concept_id"]]
    counts_by_cell: dict[str, dict[str, Counter]] = {}
    with ExitStack() as stack:
        fire_ds = _open_sds(stack, fire_path, "fire_mask")
        qa_ds = _open_sds(stack, fire_path, "algorithm_qa")
        lat_ds = _open_sds(stack, geo_path, "latitude")
        lon_ds = _open_sds(stack, geo_path, "longitude")
        shapes = {(item.height, item.width) for item in (fire_ds, qa_ds, lat_ds, lon_ds)}
        if len(shapes) != 1:
            raise ValueError("viirs_inspection_fire_geo_pixel_shape_mismatch")
        height, width = fire_ds.height, fire_ds.width
        for row in range(0, height, CHUNK_ROWS):
            row_count = min(CHUNK_ROWS, height - row)
            window = Window(0, row, width, row_count)
            partial = _aggregate_arrays(
                fire_ds.read(1, window=window), qa_ds.read(1, window=window),
                lat_ds.read(1, window=window), lon_ds.read(1, window=window),
                grid_lookup, transformer,
            )
            _merge_counts(counts_by_cell, partial)

    pairing = {
        "fire_concept_id": fire_record["concept_id"],
        "fire_product": fire_record["product_short_name"],
        "fire_collection_version": fire_record["collection_version"],
        "fire_sha256": fire_sha,
        "geolocation_concept_id": geo_record["concept_id"],
        "geolocation_product": geo_record["product_short_name"],
        "geolocation_collection_version": geo_record["collection_version"],
        "geolocation_sha256": geo_sha,
        "platform": fire_record["expected_platform"],
        "beginning_utc": fire_record["beginning_utc"],
        "ending_utc": fire_record["ending_utc"],
    }
    records: list[dict[str, Any]] = []
    for grid_id in sorted(counts_by_cell):
        counts = counts_by_cell[grid_id]
        records.append({
            **pairing,
            "grid_id": grid_id,
            "fire_mask_class_counts": dict(sorted(counts["fire_mask_class_counts"].items(),
                                                   key=lambda item: int(item[0]))),
            "algorithm_qa_raw_counts": dict(sorted(counts["algorithm_qa_raw_counts"].items(),
                                                   key=lambda item: int(item[0]))),
            "fire_mask_x_algorithm_qa_counts": dict(sorted(
                counts["fire_mask_x_algorithm_qa_counts"].items(),
                key=lambda item: tuple(int(part) for part in item[0].split(":")),
            )),
            "opportunity": "unverified",
        })
    return pairing, records


def inspect_archive(run_id: str) -> dict[str, Any]:
    """Inspect a fully downloaded, hash-pinned snapshot without writing files."""
    run_dir, manifest, plan = _load_snapshot(run_id)
    grid_path, grid_lookup = _verify_gold_pins(plan)
    pairs = _validate_product_pairs(manifest.get("product_queries"), manifest.get("inventory"))
    artifacts = _artifact_paths(run_dir, manifest)
    transformer = Transformer.from_crs("EPSG:4326", gold.GRID_CRS, always_xy=True)
    pairing_rows: list[dict[str, Any]] = []
    cell_rows: list[dict[str, Any]] = []
    for fire_record, geo_record in pairs:
        pairing, counts = _inspect_pair(
            fire_record, geo_record, artifacts, grid_lookup, transformer,
        )
        pairing_rows.append(pairing)
        if len(cell_rows) + len(counts) > MAX_PER_CELL_OUTPUT_RECORDS:
            raise ValueError("viirs_inspection_per_cell_record_limit_exceeded")
        cell_rows.extend(counts)
    source_manifest_path = _confined_path(
        ROOT, plan.get("source_archive_manifest_path"),
        "viirs_inspection_source_manifest_path_invalid",
    )
    source_manifest_sha = _sha256_file(source_manifest_path)
    snapshot_manifest_sha = _sha256_file(run_dir / "manifest.json")
    return {
        "schema_version": 1,
        "status": "dry_run",
        "run_id": manifest["run_id"],
        "archive_id": plan["archive_id"],
        "source_archive_manifest_sha256": source_manifest_sha,
        "gold_manifest_sha256": plan["gold_manifest_sha256"],
        "gold_grid_sha256": plan["gold_grid_sha256"],
        "viirs_snapshot_manifest_sha256": snapshot_manifest_sha,
        "artifact_hashes_verified": True,
        "platform_version_acquisition_pairs": pairing_rows,
        "per_cell_raw_counts": cell_rows,
        "opportunity": "unverified",
        "labels_assigned": False,
        "training_ready": False,
        "provider_requests_performed": False,
        "files_written": False,
        "grid_id_source": grid_path.relative_to(ROOT).as_posix(),
    }


def _write_report(report: dict[str, Any]) -> Path:
    if ROOT.drive.casefold() != "d:":
        raise ValueError("viirs_inspection_evidence_requires_d_drive")
    expected = ROOT / "data" / "wildfire_refresh" / "operational_viirs_inspections"
    if INSPECTION_ROOT.resolve(strict=False) != expected.resolve(strict=False):
        raise ValueError("viirs_inspection_output_path_invalid")
    INSPECTION_ROOT.mkdir(parents=True, exist_ok=True)
    root = INSPECTION_ROOT.resolve(strict=True)
    if (root != expected or not root.is_relative_to(ROOT.resolve())
            or root.drive.casefold() != "d:"):
        raise ValueError("viirs_inspection_output_path_invalid")
    run_id = outcome_archive._safe_id(report["run_id"], "run_id")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    output = root / f"{run_id}_{stamp}_{uuid.uuid4().hex[:8]}.json"
    payload = dict(report)
    payload["status"] = "written"
    payload["files_written"] = True
    payload["output_path"] = output.relative_to(ROOT).as_posix()
    body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    if len(body) > MAX_REPORT_BYTES:
        raise ValueError("viirs_inspection_report_size_limit_exceeded")
    with output.open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    return output


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True,
                        help="completed VIIRS archive run with verified raw swaths")
    parser.add_argument("--execute", action="store_true",
                        help="write the inspected report on D:; never calls providers or trains")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = inspect_archive(args.run_id)
        if args.execute:
            output = _write_report(report)
            report["status"] = "written"
            report["files_written"] = True
            report["output_path"] = output.relative_to(ROOT).as_posix()
        body = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
        if len(body.encode("utf-8")) > MAX_REPORT_BYTES:
            raise ValueError("viirs_inspection_report_size_limit_exceeded")
        print(body, flush=True)
        return 0
    except (OSError, RuntimeError, ValueError, KeyError, TypeError,
            rasterio.errors.RasterioError) as error:
        print(json.dumps({
            "status": "blocked",
            "error": f"{type(error).__name__}:{str(error)[:180]}",
            "opportunity": "unverified",
            "labels_assigned": False,
            "training_ready": False,
            "provider_requests_performed": False,
            "files_written": False,
        }, ensure_ascii=False, sort_keys=True), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
