"""Plan or archive VIIRS Level-2 fire and geolocation granules for one vintage.

The default command is offline and read-only. Network discovery requires
``--execute``. Raw data downloads additionally require ``--download`` and a
NASA Earthdata/LAADS download token in ``NASA_EARTHDATA_DOWNLOAD_TOKEN``.

This stage records sensor data and inventory only. It never creates labels or
marks a dataset ready for training.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import shutil
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse, urlunparse

import requests

import archive_operational_outcomes as outcome_archive
import wildfire_operational_catalog as operational_catalog


UTC = timezone.utc
ROOT = Path(__file__).resolve().parent
ARCHIVE_ROOT = ROOT / "data" / "wildfire_refresh" / "operational_viirs_swaths"
CATALOG_DB_PATH = (
    ROOT / "data" / "wildfire_refresh" / "operational_cycles"
    / "operational_catalog.sqlite3"
)
CMR_GRANULES_URL = "https://cmr.earthdata.nasa.gov/search/granules.umm_json"
LAADS_HOST = "ladsweb.modaps.eosdis.nasa.gov"
PAGE_SIZE = 200
MAX_PAGES_PER_PRODUCT = 20
MAX_GRANULES_PER_PRODUCT = PAGE_SIZE * MAX_PAGES_PER_PRODUCT
MAX_FILE_BYTES = 1024**3
MAX_DOWNLOAD_SECONDS = 1800
DEFAULT_MAX_TOTAL_BYTES = 10 * 1024**3
DISK_RESERVE_BYTES = 2 * 1024**3
PRODUCTS = (
    {"short_name": "VJ114", "role": "fire_detections", "platform": "NOAA-20"},
    {"short_name": "VJ214", "role": "fire_detections", "platform": "NOAA-21"},
    # These are inventory candidates only. The VJ214 companion mapping must be
    # confirmed from NASA granule/product metadata before any pairing claim.
    {"short_name": "VJ103MODLL", "role": "geolocation_candidate", "platform": "NOAA-20"},
    {"short_name": "VJ203MODLL", "role": "geolocation_candidate", "platform": "NOAA-21"},
)


class ViirsArchiveError(RuntimeError):
    """An execution failure with explicit side-effect uncertainty."""

    def __init__(self, message: str, *, network_may_have_occurred: bool,
                 writes_may_have_occurred: bool) -> None:
        super().__init__(message)
        self.network_may_have_occurred = network_may_have_occurred
        self.writes_may_have_occurred = writes_may_have_occurred


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _confined_archive_root() -> Path:
    repo_root = ROOT.resolve()
    archive_root = ARCHIVE_ROOT.resolve()
    expected_root = repo_root / "data" / "wildfire_refresh" / "operational_viirs_swaths"
    if (archive_root != expected_root or archive_root == repo_root
            or not archive_root.is_relative_to(repo_root)
            or archive_root.drive.casefold() != repo_root.drive.casefold()):
        raise ValueError("viirs_archive_output_path_invalid")
    return archive_root


def _prepare_archive_root() -> Path:
    archive_root = _confined_archive_root()
    archive_root.mkdir(parents=True, exist_ok=True)
    resolved_root = archive_root.resolve(strict=True)
    expected_root = ROOT.resolve() / "data" / "wildfire_refresh" / "operational_viirs_swaths"
    if resolved_root != expected_root or not resolved_root.is_dir():
        raise ValueError("viirs_archive_output_path_invalid")
    return resolved_root


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".{uuid.uuid4().hex}.tmp")
    body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    with temporary.open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def create_plan(archive_id: str) -> dict[str, Any]:
    safe_id = outcome_archive._safe_id(archive_id, "archive_id")
    archive_root = outcome_archive.ARCHIVE_ROOT.resolve()
    if not archive_root.is_relative_to(ROOT.resolve()):
        raise ValueError("operational_archive_root_path_invalid")
    archive_dir = (archive_root / safe_id).resolve()
    manifest_path = (archive_dir / "manifest.json").resolve()
    if (not archive_dir.is_relative_to(archive_root)
            or not manifest_path.is_relative_to(archive_dir) or not manifest_path.is_file()):
        raise FileNotFoundError("operational_archive_manifest_not_found")
    source_manifest = outcome_archive._read_json(
        manifest_path, "operational_archive_manifest_invalid"
    )
    if source_manifest.get("archive_id") != safe_id:
        raise ValueError("operational_archive_id_mismatch")

    # A failed source snapshot can still support a local, read-only plan because
    # the issue window and pinned Gold geometry are already recorded. It cannot
    # be used to contact CMR or create a VIIRS archive.
    if source_manifest.get("status") == "complete":
        source, source_manifest = outcome_archive._load_source_archive(safe_id)
        region_context = source["spatial_context"]
        issue_time, target_end = source["issue_time"], source["target_end"]
        gold_run_id = source["gold_run_id"]
        gold_manifest_path = source["gold_manifest_path"]
        gold_manifest_sha256 = source["gold_manifest_sha256"]
        grid_path, grid_sha256 = source["gold_grid_path"], source["gold_grid_sha256"]
        executable = True
    else:
        if source_manifest.get("status") not in {"failed", "partial"}:
            raise ValueError("operational_source_archive_not_complete")
        try:
            issue_time = datetime.fromisoformat(source_manifest["issue_time_utc"].replace("Z", "+00:00"))
            target_end = datetime.fromisoformat(
                source_manifest["target_end_exclusive_utc"].replace("Z", "+00:00")
            )
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("operational_source_archive_time_invalid") from error
        if (issue_time.tzinfo is None or target_end.tzinfo is None
                or target_end.astimezone(UTC) - issue_time.astimezone(UTC)
                != timedelta(hours=24)):
            raise ValueError("operational_source_archive_target_interval_invalid")
        gold_reference = source_manifest.get("gold_reference")
        if not isinstance(gold_reference, dict):
            raise ValueError("operational_source_archive_gold_reference_missing")
        gold_run_id = outcome_archive._safe_id(gold_reference.get("gold_run_id"), "gold_run_id")
        gold_manifest_path = ROOT / "data" / "wildfire_risk" / gold_run_id / "manifest.json"
        gold_manifest = outcome_archive._read_json(gold_manifest_path, "gold_manifest_invalid")
        if gold_manifest.get("status") != "complete" or gold_manifest.get("run_id") != gold_run_id:
            raise ValueError("gold_manifest_not_complete")
        expected_gold_sha = gold_reference.get("gold_manifest_sha256")
        gold_manifest_sha256 = _sha256_file(gold_manifest_path)
        if expected_gold_sha is not None and expected_gold_sha != gold_manifest_sha256:
            raise ValueError("operational_archive_gold_manifest_pin_mismatch")
        grid_path = outcome_archive._gold_output_path_by_suffix(
            gold_manifest, "gold/grid_5000m.parquet", "gold_grid"
        )
        grid_entry = outcome_archive._gold_output_entry(gold_manifest, grid_path, "gold_grid")
        grid_sha256 = grid_entry["sha256"]
        region_context = outcome_archive._load_gold_spatial_context(gold_manifest, gold_run_id)
        executable = False

    region = region_context["study_region_geometry"]
    west, south, east, north = (float(value) for value in region.bounds)
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError("viirs_study_region_bbox_invalid")
    return {
        "status": "dry_run",
        "archive_id": safe_id,
        "source_archive_status": source_manifest.get("status"),
        "source_archive_manifest_path": manifest_path.relative_to(ROOT).as_posix(),
        "source_archive_manifest_sha256": _sha256_file(manifest_path),
        "gold_run_id": gold_run_id,
        "gold_manifest_path": gold_manifest_path.relative_to(ROOT).as_posix(),
        "gold_manifest_sha256": gold_manifest_sha256,
        "gold_grid_path": grid_path.relative_to(ROOT).as_posix(),
        "gold_grid_sha256": grid_sha256,
        "study_region_path": region_context["study_region_path"].relative_to(ROOT).as_posix(),
        "study_region_sha256": region_context["study_region_sha256"],
        "target_start_utc": _utc_text(issue_time),
        "target_end_exclusive_utc": _utc_text(target_end),
        "cmr_temporal_boundary": "exclusive",
        "cmr_bbox_west_south_east_north": [west, south, east, north],
        "cmr_bbox_is_candidate_filter_only": True,
        "products": list(PRODUCTS),
        "output_root": ARCHIVE_ROOT.relative_to(ROOT).as_posix(),
        "executable_source_archive": executable,
        "blockers": [] if executable else ["source_archive_not_complete"],
        "network_requests_performed": False,
        "files_written": False,
        "pairing_status": "unverified_until_product_metadata_review",
        "labels_assigned": False,
        "training_ready": False,
    }


def _umm_size(umm: dict[str, Any]) -> int | None:
    data_granule = umm.get("DataGranule")
    if not isinstance(data_granule, dict):
        return None
    entries = data_granule.get("ArchiveAndDistributionInformation")
    if not isinstance(entries, list):
        return None
    sizes = [entry.get("SizeInBytes") for entry in entries if isinstance(entry, dict)
             and isinstance(entry.get("SizeInBytes"), int)
             and not isinstance(entry.get("SizeInBytes"), bool)
             and entry["SizeInBytes"] >= 0]
    distinct_sizes = set(sizes)
    return next(iter(distinct_sizes)) if len(distinct_sizes) == 1 else None


def _granule_record(item: dict[str, Any], product: dict[str, str]) -> dict[str, Any]:
    umm = item.get("umm")
    meta = item.get("meta")
    if not isinstance(umm, dict) or not isinstance(meta, dict):
        raise ValueError("cmr_umm_granule_schema_invalid")
    collection = umm.get("CollectionReference")
    collection = collection if isinstance(collection, dict) else {}
    short_name = collection.get("ShortName")
    version = collection.get("VersionId")
    if short_name != product["short_name"]:
        raise ValueError(f"cmr_product_identity_mismatch:{product['short_name']}")
    if not isinstance(version, str) or not version.strip():
        raise ValueError(f"cmr_collection_version_missing:{product['short_name']}")
    temporal = umm.get("TemporalExtent")
    temporal = temporal.get("RangeDateTime", {}) if isinstance(temporal, dict) else {}
    platforms_raw = umm.get("Platforms")
    platforms = [entry.get("ShortName") for entry in platforms_raw
                 if isinstance(entry, dict) and isinstance(entry.get("ShortName"), str)] \
        if isinstance(platforms_raw, list) else []
    aliases = {
        "NOAA-20": {"NOAA20", "JPSS1"},
        "NOAA-21": {"NOAA21", "JPSS2"},
    }[product["platform"]]
    normalized_platforms = {re.sub(r"[^A-Z0-9]", "", value.upper()) for value in platforms}
    if not normalized_platforms.intersection(aliases):
        raise ValueError(f"cmr_platform_identity_mismatch:{product['short_name']}")
    urls: list[dict[str, str]] = []
    related = umm.get("RelatedUrls")
    if isinstance(related, list):
        for entry in related:
            if not isinstance(entry, dict) or not isinstance(entry.get("URL"), str):
                continue
            parsed = urlparse(entry["URL"])
            if parsed.scheme == "https" and parsed.hostname == LAADS_HOST:
                urls.append({"url": entry["URL"], "type": str(entry.get("Type", "")),
                             "subtype": str(entry.get("Subtype", ""))})
    return {
        "concept_id": meta.get("concept-id"),
        "revision_id": meta.get("revision-id"),
        "granule_ur": umm.get("GranuleUR"),
        "product_short_name": short_name,
        "collection_version": version,
        "collection_entry_title": collection.get("EntryTitle"),
        "expected_platform": product["platform"],
        "platforms_from_cmr": platforms,
        "role": product["role"],
        "beginning_utc": temporal.get("BeginningDateTime"),
        "ending_utc": temporal.get("EndingDateTime"),
        "size_bytes": _umm_size(umm),
        "laads_download_links": urls,
        "download_status": "not_requested",
    }


def _search_product(product: dict[str, str], start: str, end: str,
                    bbox: list[float]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    params: dict[str, Any] = {
        "provider": "LAADS",
        "short_name": product["short_name"],
        "temporal": f"{start},{end}",
        "bounding_box": ",".join(f"{value:.6f}" for value in bbox),
        "options[temporal][exclude_boundary]": "true",
        "sort_key[]": ["start_date", "concept_id"],
        "page_size": PAGE_SIZE,
    }
    headers = {"Accept": "application/vnd.nasa.cmr.umm_results+json; version=1.6.4"}
    after: str | None = None
    seen: set[str] = set()
    results: list[dict[str, Any]] = []
    collection_versions: set[str] = set()
    reported_hits: int | None = None
    pages = 0
    for _page in range(MAX_PAGES_PER_PRODUCT):
        request_headers = dict(headers)
        if after:
            request_headers["CMR-Search-After"] = after
        try:
            response = requests.get(CMR_GRANULES_URL, params=params, headers=request_headers,
                                    timeout=(10, 45))
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as error:
            raise RuntimeError(f"cmr_search_failed:{product['short_name']}:{type(error).__name__}") from error
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise ValueError(f"cmr_umm_results_invalid:{product['short_name']}")
        pages += 1
        raw_hits = response.headers.get("CMR-Hits")
        if raw_hits is not None:
            try:
                page_hits = int(raw_hits)
            except ValueError as error:
                raise ValueError("cmr_hits_header_invalid") from error
            if page_hits < 0 or (reported_hits is not None and reported_hits != page_hits):
                raise ValueError("cmr_hits_header_changed_during_pagination")
            reported_hits = page_hits
        for item in payload["items"]:
            record = _granule_record(item, product)
            concept_id = record.get("concept_id")
            if not isinstance(concept_id, str) or not concept_id:
                raise ValueError("cmr_granule_concept_id_missing")
            collection_versions.add(record["collection_version"])
            if concept_id in seen:
                raise ValueError("cmr_duplicate_granule_across_pages")
            seen.add(concept_id)
            results.append(record)
            if len(results) > MAX_GRANULES_PER_PRODUCT:
                raise ValueError(f"cmr_result_limit_exceeded:{product['short_name']}")
        after = response.headers.get("CMR-Search-After")
        if not after:
            if reported_hits is None:
                raise ValueError(f"cmr_hits_header_missing:{product['short_name']}")
            if len(results) != reported_hits:
                raise ValueError(f"cmr_inventory_incomplete:{product['short_name']}")
            if len(collection_versions) > 1:
                raise ValueError(f"cmr_collection_versions_mixed:{product['short_name']}")
            return results, {
                "short_name": product["short_name"],
                "role": product["role"],
                "expected_platform": product["platform"],
                "provider": "LAADS",
                "retrieved_at_utc": _utc_text(datetime.now(UTC)),
                "reported_hit_count": reported_hits,
                "returned_count": len(results),
                "collection_version": (next(iter(collection_versions))
                                       if len(collection_versions) == 1 else None),
                "page_count": pages,
                "inventory_complete": True,
                "temporal_gap_assessment": "not_evaluated",
            }
    raise ValueError(f"cmr_page_limit_exceeded:{product['short_name']}")


def _laads_api_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != LAADS_HOST:
        raise ValueError("laads_download_host_not_allowed")
    prefix = "/api/v2/content/archives/"
    if parsed.path.startswith(prefix):
        path = parsed.path
    elif parsed.path.startswith("/archive/"):
        path = prefix + parsed.path[len("/archive/"):]
    else:
        raise ValueError("laads_download_path_not_allowed")
    return urlunparse(("https", LAADS_HOST, path, "", parsed.query, ""))


def _download_one(url: str, destination: Path, token: str,
                  expected_bytes: int, remaining_bytes: int) -> dict[str, Any]:
    if not token or any(char in token for char in "\r\n"):
        raise ValueError("nasa_earthdata_download_token_invalid")
    if not isinstance(expected_bytes, int) or expected_bytes <= 0:
        raise ValueError("laads_metadata_size_invalid")
    byte_limit = min(MAX_FILE_BYTES, expected_bytes, remaining_bytes)
    if byte_limit != expected_bytes:
        raise ValueError("laads_download_metadata_exceeds_budget")
    request_url = _laads_api_url(url)
    headers = {"Authorization": f"Bearer {token}", "X-Requested-With": "XMLHttpRequest",
               "Accept-Encoding": "identity"}
    response = None
    try:
        response = requests.get(request_url, headers=headers, stream=True,
                                timeout=(20, 90), allow_redirects=False)
        if response.is_redirect or response.is_permanent_redirect:
            location = response.headers.get("Location", "")
            redirected = urlparse(urljoin(request_url, location))
            if redirected.scheme != "https" or redirected.hostname != LAADS_HOST:
                raise ValueError("laads_cross_host_redirect_rejected")
            response.close()
            response = requests.get(redirected.geturl(), headers=headers, stream=True,
                                    timeout=(20, 90), allow_redirects=False)
            if response.is_redirect or response.is_permanent_redirect:
                raise ValueError("laads_multiple_redirects_rejected")
        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "").casefold()
        if any(marker in content_type for marker in ("text/html", "application/json", "xml")):
            raise ValueError("laads_download_returned_metadata_page")
        content_length = response.headers.get("Content-Length")
        if content_length:
            try:
                declared_bytes = int(content_length)
            except ValueError as error:
                raise ValueError("laads_content_length_invalid") from error
            if declared_bytes != expected_bytes:
                raise ValueError("laads_download_metadata_size_mismatch")
        digest = hashlib.sha256()
        total_bytes = 0
        deadline = time.monotonic() + MAX_DOWNLOAD_SECONDS
        partial_path = destination.with_name(destination.name + ".partial")
        with partial_path.open("xb") as stream:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if time.monotonic() > deadline:
                    raise TimeoutError("laads_download_wall_clock_limit_exceeded")
                if not chunk:
                    continue
                total_bytes += len(chunk)
                if total_bytes > byte_limit:
                    raise ValueError("laads_download_size_limit_exceeded")
                stream.write(chunk)
                digest.update(chunk)
            stream.flush()
            os.fsync(stream.fileno())
        if total_bytes != expected_bytes:
            raise ValueError("laads_download_metadata_size_mismatch")
        if content_length and total_bytes != int(content_length):
            raise ValueError("laads_download_content_length_mismatch")
        os.replace(partial_path, destination)
        return {"path": destination.name, "bytes": total_bytes, "sha256": digest.hexdigest()}
    except (requests.RequestException, OSError) as error:
        raise RuntimeError(f"laads_download_failed:{type(error).__name__}") from error
    finally:
        if response is not None:
            response.close()


def _select_download_url(record: dict[str, Any]) -> str:
    links = record["laads_download_links"]
    data_links = [entry["url"] for entry in links
                  if entry.get("type", "").casefold() in {"get data", "get data via direct access"}]
    candidates = data_links or [entry["url"] for entry in links]
    if len(candidates) != 1:
        raise ValueError("laads_download_link_not_unique")
    return candidates[0]


def _download_preflight(inventory: list[dict[str, Any]], max_total_bytes: int) -> int:
    if not 0 < max_total_bytes <= 50 * 1024**3:
        raise ValueError("viirs_max_total_bytes_out_of_range")
    sizes = [record.get("size_bytes") for record in inventory]
    if any(not isinstance(size, int) or isinstance(size, bool) for size in sizes):
        raise ValueError("viirs_download_requires_known_size_for_every_granule")
    if any(size <= 0 or size > MAX_FILE_BYTES for size in sizes):
        raise ValueError("viirs_download_per_file_size_limit_exceeded")
    total = sum(sizes)
    if total > max_total_bytes:
        raise ValueError("viirs_download_total_size_limit_exceeded")
    if shutil.disk_usage(ROOT).free < total + DISK_RESERVE_BYTES:
        raise ValueError("viirs_download_disk_reserve_unavailable")
    return total


def _validate_inventory_structure(product_queries: Any, inventory: Any) -> None:
    expected_platforms = {product["short_name"]: product["platform"] for product in PRODUCTS}
    expected_roles = {product["short_name"]: product["role"] for product in PRODUCTS}
    if not isinstance(product_queries, list) or not isinstance(inventory, list):
        raise ValueError("viirs_inventory_schema_invalid")
    query_map: dict[str, dict[str, Any]] = {}
    for query in product_queries:
        name = query.get("short_name") if isinstance(query, dict) else None
        if (not isinstance(name, str) or name not in expected_platforms
                or name in query_map):
            raise ValueError("viirs_inventory_product_query_mismatch")
        query_map[name] = query
    if set(query_map) != set(expected_platforms):
        raise ValueError("viirs_inventory_product_query_mismatch")
    for name, query in query_map.items():
        reported = query.get("reported_hit_count")
        returned = query.get("returned_count")
        version = query.get("collection_version")
        if (query.get("inventory_complete") is not True
                or query.get("expected_platform") != expected_platforms[name]
                or query.get("role") != expected_roles[name]
                or not isinstance(reported, int) or isinstance(reported, bool) or reported < 0
                or not isinstance(returned, int) or isinstance(returned, bool)
                or returned != reported
                or (version is not None and (not isinstance(version, str) or not version.strip()))
                or (returned > 0 and not isinstance(version, str))):
            raise ValueError("viirs_inventory_product_query_invalid")
    if sum(query["returned_count"] for query in query_map.values()) != len(inventory):
        raise ValueError("viirs_inventory_product_query_count_mismatch")

    aliases = {"NOAA-20": {"NOAA20", "JPSS1"}, "NOAA-21": {"NOAA21", "JPSS2"}}
    counts = {name: 0 for name in expected_platforms}
    seen_concepts: set[str] = set()
    for record in inventory:
        if not isinstance(record, dict):
            raise ValueError("viirs_inventory_record_invalid")
        name = record.get("product_short_name")
        concept_id = record.get("concept_id")
        size_bytes = record.get("size_bytes")
        version = record.get("collection_version")
        platforms = record.get("platforms_from_cmr")
        if (not isinstance(name, str) or name not in expected_platforms
                or not isinstance(concept_id, str) or not concept_id
                or concept_id in seen_concepts
                or record.get("expected_platform") != expected_platforms[name]
                or record.get("role") != expected_roles[name]
                or version != query_map[name].get("collection_version")
                or (size_bytes is not None and (
                    not isinstance(size_bytes, int) or isinstance(size_bytes, bool)
                    or size_bytes < 0
                ))
                or not isinstance(platforms, list) or not platforms
                or any(not isinstance(value, str) for value in platforms)):
            raise ValueError("viirs_inventory_record_identity_mismatch")
        normalized_platforms = {
            re.sub(r"[^A-Z0-9]", "", value.upper()) for value in platforms
        }
        if not normalized_platforms.intersection(aliases[expected_platforms[name]]):
            raise ValueError("viirs_inventory_platform_identity_mismatch")
        seen_concepts.add(concept_id)
        counts[name] += 1
    if any(counts[name] != query_map[name]["returned_count"] for name in expected_platforms):
        raise ValueError("viirs_inventory_product_count_mismatch")


def _parse_inventory_time(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("viirs_inventory_time_missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("viirs_inventory_time_invalid") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("viirs_inventory_time_timezone_missing")
    return parsed.astimezone(UTC)


def _validate_inventory_time_scope(inventory: list[dict[str, Any]],
                                   source_plan: dict[str, Any]) -> None:
    target_start = _parse_inventory_time(source_plan.get("target_start_utc"))
    target_end = _parse_inventory_time(source_plan.get("target_end_exclusive_utc"))
    if target_end - target_start != timedelta(hours=24):
        raise ValueError("viirs_inventory_plan_window_invalid")
    for record in inventory:
        beginning = _parse_inventory_time(record.get("beginning_utc"))
        ending = _parse_inventory_time(record.get("ending_utc"))
        if beginning >= ending or beginning >= target_end or ending <= target_start:
            raise ValueError("viirs_inventory_granule_outside_target_window")


def validate_existing_snapshot(run_id: str, expected_source_manifest_sha256: str) -> dict[str, Any]:
    """Validate a local VIIRS snapshot, including hashes of downloaded raw files."""
    safe_id = outcome_archive._safe_id(run_id, "run_id")
    root = _confined_archive_root()
    run_dir_candidate = root / safe_id
    manifest_candidate = run_dir_candidate / "manifest.json"
    run_dir = run_dir_candidate.resolve()
    manifest_path = manifest_candidate.resolve()
    if (not run_dir.is_relative_to(root) or run_dir == root
            or not manifest_path.is_relative_to(run_dir) or not manifest_path.is_file()
            or run_dir_candidate.is_symlink() or manifest_candidate.is_symlink()
            or manifest_path.stat().st_size > 32 * 1024 * 1024):
        raise ValueError("viirs_snapshot_path_invalid")
    manifest = outcome_archive._read_json(manifest_path, "viirs_snapshot_manifest_invalid")
    if manifest.get("run_id") != safe_id:
        raise ValueError("viirs_snapshot_run_id_mismatch")
    source_plan = manifest.get("source_plan")
    if (not isinstance(source_plan, dict)
            or source_plan.get("source_archive_manifest_sha256")
            != expected_source_manifest_sha256):
        raise ValueError("viirs_snapshot_source_pin_mismatch")
    archive_id = source_plan.get("archive_id")
    if not isinstance(archive_id, str):
        raise ValueError("viirs_snapshot_source_id_invalid")
    current_plan = create_plan(archive_id)
    if (current_plan.get("blockers") or not current_plan.get("executable_source_archive")
            or current_plan.get("source_archive_manifest_sha256")
            != expected_source_manifest_sha256 or source_plan != current_plan):
        raise ValueError("viirs_snapshot_source_changed")

    inventory = manifest.get("inventory")
    if (manifest.get("inventory_complete") is not True
            or not isinstance(inventory, list)
            or manifest.get("inventory_count") != len(inventory)
            or manifest.get("labels_assigned") is not False
            or manifest.get("training_ready") is not False
            or manifest.get("pairing_status") != "unverified_until_product_metadata_review"
            or manifest.get("observability_status") != "not_evaluated_from_swath_pixels"):
        raise ValueError("viirs_snapshot_inventory_incomplete")
    _validate_inventory_structure(manifest.get("product_queries"), inventory)
    if manifest.get("products") != list(PRODUCTS):
        raise ValueError("viirs_snapshot_product_list_mismatch")
    _validate_inventory_time_scope(inventory, current_plan)
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list):
        raise ValueError("viirs_snapshot_artifacts_invalid")
    if manifest.get("status") == "inventory_complete":
        if (manifest.get("download_requested") is not False
                or manifest.get("download_status") != "not_requested" or artifacts):
            raise ValueError("viirs_snapshot_inventory_status_mismatch")
        return {"status": "inventory_complete", "run_id": safe_id,
                "inventory_count": len(inventory), "raw_artifacts_verified": False}
    if (manifest.get("status") != "complete"
            or manifest.get("download_requested") is not True
            or manifest.get("download_status") != "complete"
            or len(artifacts) != len(inventory)):
        raise ValueError("viirs_snapshot_download_status_mismatch")

    records_by_concept = {record["concept_id"]: record for record in inventory}
    seen_artifacts: set[str] = set()
    total_bytes = 0
    raw_root = run_dir / "raw"
    if raw_root.is_symlink() or not raw_root.is_dir():
        raise ValueError("viirs_snapshot_raw_directory_invalid")
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise ValueError("viirs_snapshot_artifact_invalid")
        concept_id = artifact.get("concept_id")
        record = records_by_concept.get(concept_id) if isinstance(concept_id, str) else None
        relative = artifact.get("path")
        digest = artifact.get("sha256")
        if (record is None or concept_id in seen_artifacts
                or artifact.get("product_short_name") != record.get("product_short_name")
                or not isinstance(relative, str) or "\\" in relative
                or not relative.startswith("raw/")
                or re.fullmatch(r"raw/[A-Za-z0-9_.-]{1,200}", relative) is None
                or artifact.get("bytes") != record.get("size_bytes")
                or not isinstance(artifact.get("bytes"), int)
                or isinstance(artifact.get("bytes"), bool)
                or artifact.get("bytes", 0) <= 0
                or artifact.get("bytes", 0) > MAX_FILE_BYTES
                or not isinstance(digest, str) or re.fullmatch(r"[a-fA-F0-9]{64}", digest) is None):
            raise ValueError("viirs_snapshot_artifact_identity_mismatch")
        artifact_path_candidate = run_dir / relative
        artifact_path = artifact_path_candidate.resolve()
        if (not artifact_path.is_relative_to(raw_root.resolve())
                or artifact_path == raw_root.resolve()
                or artifact_path_candidate.is_symlink()
                or not artifact_path.is_file()
                or artifact_path.stat().st_size != artifact["bytes"]
                or _sha256_file(artifact_path) != digest):
            raise ValueError("viirs_snapshot_artifact_digest_mismatch")
        seen_artifacts.add(concept_id)
        total_bytes += artifact["bytes"]
    if total_bytes > 50 * 1024**3 or len(seen_artifacts) != len(inventory):
        raise ValueError("viirs_snapshot_artifact_budget_mismatch")
    if manifest.get("downloaded_bytes") != total_bytes:
        raise ValueError("viirs_snapshot_downloaded_byte_count_mismatch")
    return {"status": "complete", "run_id": safe_id,
            "inventory_count": len(inventory), "raw_artifact_bytes_verified": total_bytes,
            "raw_artifacts_verified": True}


def _download_into_run(run_dir: Path, manifest: dict[str, Any],
                       inventory: list[dict[str, Any]], token: str,
                       max_total_bytes: int,
                       activity: dict[str, bool] | None = None) -> dict[str, Any]:
    artifact_root = run_dir / "raw"
    artifact_root.mkdir()
    total_bytes = 0
    try:
        for index, record in enumerate(inventory):
            url = _select_download_url(record)
            original_name = Path(urlparse(url).path).name
            safe_name = re.sub(r"[^A-Za-z0-9_.-]", "_", original_name)[:180]
            if not safe_name:
                raise ValueError("laads_filename_invalid")
            filename = f"{index:05d}_{record['product_short_name']}_{safe_name}"
            remaining_inventory_bytes = sum(item["size_bytes"] for item in inventory[index:])
            if shutil.disk_usage(ROOT).free < remaining_inventory_bytes + DISK_RESERVE_BYTES:
                raise ValueError("viirs_download_disk_reserve_lost")
            if activity is not None:
                activity["network"] = True
            result = _download_one(url, artifact_root / filename, token,
                                   record["size_bytes"], max_total_bytes - total_bytes)
            result.update({"path": f"raw/{filename}",
                           "concept_id": record["concept_id"],
                           "product_short_name": record["product_short_name"]})
            manifest["artifacts"].append(result)
            total_bytes += result["bytes"]
            record["download_status"] = "complete"
        manifest["download_status"] = "complete"
        manifest["downloaded_bytes"] = total_bytes
        manifest["status"] = "complete"
    except Exception as error:
        manifest["download_status"] = "failed_or_partial"
        manifest["status"] = "partial"
        manifest["error_code"] = f"{type(error).__name__}:{str(error)[:120]}"
        manifest["partial_files"] = [
            path.relative_to(run_dir).as_posix()
            for path in run_dir.rglob("*.partial") if path.is_file()
        ]
    finally:
        manifest["inventory"] = inventory
        _write_json_atomic(run_dir / "manifest.json", manifest)
    manifest["manifest_path"] = (run_dir / "manifest.json").relative_to(ROOT).as_posix()
    return manifest


def _new_run_id(created_at: datetime) -> str:
    return f"{created_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"


def _new_run_directory(
    output_root: Path, created_at: datetime, *, run_id: str | None = None,
) -> tuple[str, Path]:
    run_id = run_id or _new_run_id(created_at)
    run_dir = output_root / run_id
    if not run_dir.resolve().is_relative_to(output_root):
        raise ValueError("viirs_archive_run_path_invalid")
    run_dir.mkdir(parents=False, exist_ok=False)
    run_dir = run_dir.resolve(strict=True)
    if not run_dir.is_relative_to(output_root):
        raise ValueError("viirs_archive_run_path_invalid")
    return run_id, run_dir


def execute(archive_id: str, download: bool = False,
            max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES) -> dict[str, Any]:
    activity = {"network": False, "writes": False}
    try:
        return _execute_impl(archive_id, download, max_total_bytes, activity)
    except Exception as error:
        if isinstance(error, ViirsArchiveError):
            raise
        raise ViirsArchiveError(
            str(error), network_may_have_occurred=activity["network"],
            writes_may_have_occurred=activity["writes"],
        ) from error


def _execute_impl(archive_id: str, download: bool, max_total_bytes: int,
                  activity: dict[str, bool]) -> dict[str, Any]:
    plan = create_plan(archive_id)
    if plan["blockers"]:
        raise ValueError("viirs_archive_source_blocked:source_archive_not_complete")
    source_end = datetime.fromisoformat(plan["target_end_exclusive_utc"].replace("Z", "+00:00"))
    if datetime.now(UTC) < source_end:
        raise ValueError("viirs_archive_window_not_finished")
    if (ROOT.resolve() == Path(__file__).resolve().parent
            and ROOT.drive.casefold() != "d:"):
        raise ValueError("viirs_archive_requires_d_drive_workspace")
    output_root = _confined_archive_root()
    token = os.environ.get("NASA_EARTHDATA_DOWNLOAD_TOKEN", "")
    if download:
        if not token:
            raise ValueError("nasa_earthdata_download_token_missing")
        if any(char in token for char in "\r\n"):
            raise ValueError("nasa_earthdata_download_token_invalid")

    activity["writes"] = True
    output_root = _prepare_archive_root()
    created_at = datetime.now(UTC)
    run_id = _new_run_id(created_at)
    source_hash = plan.get("source_archive_manifest_sha256")
    run_dir = output_root / run_id
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "run_id": run_id,
        "created_at_utc": _utc_text(created_at),
        "status": "running",
        "source_plan": plan,
        "products": list(PRODUCTS),
        "product_queries": [],
        "inventory": [],
        "inventory_count": 0,
        "inventory_known_size_bytes": 0,
        "inventory_unknown_size_count": 0,
        "inventory_complete": False,
        "network_requests_performed": False,
        "files_written": True,
        "download_requested": download,
        "download_status": "not_requested" if not download else "pending",
        "artifacts": [],
        "pairing_status": "unverified_until_product_metadata_review",
        "observability_status": "not_evaluated_from_swath_pixels",
        "labels_assigned": False,
        "training_ready": False,
    }
    try:
        if not isinstance(source_hash, str):
            raise ValueError("viirs_source_manifest_hash_missing")
        operational_catalog.reserve_viirs_snapshot(
            run_id, archive_id, source_hash,
            root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=outcome_archive.ARCHIVE_ROOT,
            viirs_root=ARCHIVE_ROOT,
            target_end_utc=plan["target_end_exclusive_utc"],
            created_at_utc=created_at,
        )
        run_id, run_dir = _new_run_directory(output_root, created_at, run_id=run_id)
        _write_json_atomic(run_dir / "manifest.json", manifest)
        operational_catalog.register_viirs_snapshot(
            run_id, root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
        )
    except Exception as error:
        try:
            operational_catalog.update_retry_state(
                "snapshot", run_id, retry_state="held", review_state="required",
                review_reason="viirs_attempt_initialization_failed",
                last_error=type(error).__name__, root=ROOT, db_path=CATALOG_DB_PATH,
            )
        except Exception:
            pass
        raise

    inventory: list[dict[str, Any]] = []
    product_queries: list[dict[str, Any]] = []
    try:
        for product in PRODUCTS:
            activity["network"] = True
            product_records, query_summary = _search_product(
                product, plan["target_start_utc"], plan["target_end_exclusive_utc"],
                plan["cmr_bbox_west_south_east_north"],
            )
            inventory.extend(product_records)
            product_queries.append(query_summary)

        known_sizes = [entry["size_bytes"] for entry in inventory
                       if isinstance(entry.get("size_bytes"), int)
                       and not isinstance(entry.get("size_bytes"), bool)]
        unknown_size_count = sum(entry["size_bytes"] is None for entry in inventory)
        known_total = sum(known_sizes)
        if download:
            known_total = _download_preflight(inventory, max_total_bytes)
            unknown_size_count = 0

        manifest.update({
            "status": "inventory_complete",
            "product_queries": product_queries,
            "inventory": inventory,
            "inventory_count": len(inventory),
            "inventory_known_size_bytes": known_total,
            "inventory_unknown_size_count": unknown_size_count,
            "inventory_complete": True,
            "network_requests_performed": True,
            "download_status": "failed_or_partial" if download else "not_requested",
        })
        if download:
            activity["network"] = activity["network"] or bool(inventory)
            result = _download_into_run(
                run_dir, manifest, inventory, token, max_total_bytes, activity=activity
            )
        else:
            _write_json_atomic(run_dir / "manifest.json", manifest)
            result = manifest
        registered = operational_catalog.register_viirs_snapshot(
            run_id, root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
        )
        result["catalog_status"] = registered["status"]
        result["manifest_path"] = (run_dir / "manifest.json").relative_to(ROOT).as_posix()
        return result
    except Exception as error:
        manifest["status"] = "partial" if inventory else "failed"
        manifest["inventory"] = inventory
        manifest["product_queries"] = product_queries
        manifest["inventory_count"] = len(inventory)
        manifest["inventory_complete"] = bool(product_queries and len(product_queries) == len(PRODUCTS))
        manifest["network_requests_performed"] = activity["network"]
        manifest["files_written"] = activity["writes"]
        manifest["error_code"] = f"{type(error).__name__}:{str(error)[:120]}"
        try:
            _write_json_atomic(run_dir / "manifest.json", manifest)
            operational_catalog.register_viirs_snapshot(
                run_id, root=ROOT, db_path=CATALOG_DB_PATH,
                source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
            )
        except Exception as record_error:
            try:
                operational_catalog.update_retry_state(
                    "snapshot", run_id, retry_state="held", review_state="required",
                    review_reason="viirs_failed_attempt_recording_failed",
                    last_error=type(record_error).__name__, root=ROOT,
                    db_path=CATALOG_DB_PATH,
                )
            except Exception:
                pass
        raise


def download_existing_inventory(inventory_run_id: str,
                                max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES) -> dict[str, Any]:
    activity = {"network": False, "writes": False}
    try:
        return _download_existing_inventory_impl(inventory_run_id, max_total_bytes, activity)
    except Exception as error:
        if isinstance(error, ViirsArchiveError):
            raise
        raise ViirsArchiveError(
            str(error), network_may_have_occurred=activity["network"],
            writes_may_have_occurred=activity["writes"],
        ) from error


def _download_existing_inventory_impl(
    inventory_run_id: str, max_total_bytes: int, activity: dict[str, bool],
) -> dict[str, Any]:
    safe_id = outcome_archive._safe_id(inventory_run_id, "inventory_run_id")
    root = _confined_archive_root()
    inventory_dir = (root / safe_id).resolve()
    manifest_path = (inventory_dir / "manifest.json").resolve()
    if (not inventory_dir.is_relative_to(root) or not manifest_path.is_relative_to(inventory_dir)
            or not manifest_path.is_file()):
        raise FileNotFoundError("viirs_inventory_snapshot_not_found")
    if manifest_path.stat().st_size > 32 * 1024 * 1024:
        raise ValueError("viirs_inventory_manifest_too_large")
    parent = outcome_archive._read_json(manifest_path, "viirs_inventory_manifest_invalid")
    source_plan = parent.get("source_plan")
    inventory = parent.get("inventory")
    product_queries = parent.get("product_queries")
    if (parent.get("status") != "inventory_complete"
            or parent.get("run_id") != safe_id
            or parent.get("inventory_complete") is not True
            or parent.get("download_requested") is not False
            or parent.get("download_status") != "not_requested"
            or not isinstance(source_plan, dict)
            or not isinstance(inventory, list)
            or parent.get("inventory_count") != len(inventory)):
        raise ValueError("viirs_inventory_snapshot_not_downloadable")
    _validate_inventory_structure(product_queries, inventory)
    for record in inventory:
        _laads_api_url(_select_download_url(record))
        if record.get("size_bytes") is None:
            raise ValueError("viirs_download_requires_known_size_for_every_granule")
    archive_id = source_plan.get("archive_id")
    if not isinstance(archive_id, str):
        raise ValueError("viirs_inventory_source_id_missing")
    plan = create_plan(archive_id)
    if (plan.get("blockers") or not plan.get("executable_source_archive")
            or plan.get("source_archive_manifest_sha256")
            != source_plan.get("source_archive_manifest_sha256")
            or source_plan != plan):
        raise ValueError("viirs_inventory_source_manifest_changed")
    if parent.get("products") != list(PRODUCTS):
        raise ValueError("viirs_inventory_product_list_mismatch")
    _validate_inventory_time_scope(inventory, plan)
    source_end = datetime.fromisoformat(plan["target_end_exclusive_utc"].replace("Z", "+00:00"))
    if datetime.now(UTC) < source_end:
        raise ValueError("viirs_archive_window_not_finished")
    if ROOT.drive.casefold() != "d:":
        raise ValueError("viirs_archive_requires_d_drive_workspace")
    token = os.environ.get("NASA_EARTHDATA_DOWNLOAD_TOKEN", "")
    if not token:
        raise ValueError("nasa_earthdata_download_token_missing")
    if any(char in token for char in "\r\n"):
        raise ValueError("nasa_earthdata_download_token_invalid")
    total_bytes = _download_preflight(inventory, max_total_bytes)
    parent_sha256 = _sha256_file(manifest_path)
    activity["writes"] = True
    output_root = _prepare_archive_root()
    created_at = datetime.now(UTC)
    run_id = _new_run_id(created_at)
    run_dir = output_root / run_id
    copied_inventory = copy.deepcopy(inventory)
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "run_id": run_id,
        "created_at_utc": _utc_text(created_at),
        "status": "running",
        "source_plan": plan,
        "inventory_parent": {
            "run_id": safe_id,
            "manifest_path": manifest_path.relative_to(ROOT).as_posix(),
            "manifest_sha256": parent_sha256,
        },
        "products": copy.deepcopy(parent.get("products", [])),
        "product_queries": copy.deepcopy(parent.get("product_queries", [])),
        "inventory": copied_inventory,
        "inventory_count": len(copied_inventory),
        "inventory_known_size_bytes": total_bytes,
        "inventory_unknown_size_count": 0,
        "inventory_complete": True,
        "network_requests_performed": False,
        "files_written": True,
        "download_requested": True,
        "download_status": "pending",
        "artifacts": [],
        "pairing_status": "unverified_until_product_metadata_review",
        "observability_status": "not_evaluated_from_swath_pixels",
        "labels_assigned": False,
        "training_ready": False,
    }
    try:
        operational_catalog.reserve_viirs_snapshot(
            run_id, archive_id, plan["source_archive_manifest_sha256"],
            root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
            target_end_utc=plan["target_end_exclusive_utc"],
            created_at_utc=created_at,
        )
        run_id, run_dir = _new_run_directory(output_root, created_at, run_id=run_id)
        _write_json_atomic(run_dir / "manifest.json", manifest)
        operational_catalog.register_viirs_snapshot(
            run_id, root=ROOT, db_path=CATALOG_DB_PATH,
            source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
        )
    except Exception as error:
        try:
            operational_catalog.update_retry_state(
                "snapshot", run_id, retry_state="held", review_state="required",
                review_reason="viirs_download_attempt_initialization_failed",
                last_error=type(error).__name__, root=ROOT, db_path=CATALOG_DB_PATH,
            )
        except Exception:
            pass
        raise
    try:
        result = _download_into_run(
            run_dir, manifest, copied_inventory, token, max_total_bytes, activity=activity
        )
    except Exception as error:
        manifest.update({
            "status": "partial" if activity["network"] or activity["writes"] else "failed",
            "download_status": "failed_or_partial",
            "network_requests_performed": activity["network"],
            "files_written": activity["writes"],
            "error_code": f"{type(error).__name__}:{str(error)[:120]}",
        })
        try:
            _write_json_atomic(run_dir / "manifest.json", manifest)
            operational_catalog.register_viirs_snapshot(
                run_id, root=ROOT, db_path=CATALOG_DB_PATH,
                source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
            )
        except Exception as record_error:
            try:
                operational_catalog.update_retry_state(
                    "snapshot", run_id, retry_state="held", review_state="required",
                    review_reason="viirs_download_failure_recording_failed",
                    last_error=type(record_error).__name__, root=ROOT,
                    db_path=CATALOG_DB_PATH,
                )
            except Exception:
                pass
        raise
    registered = operational_catalog.register_viirs_snapshot(
        run_id, root=ROOT, db_path=CATALOG_DB_PATH,
        source_root=outcome_archive.ARCHIVE_ROOT, viirs_root=ARCHIVE_ROOT,
    )
    result["catalog_status"] = registered["status"]
    result["inventory_parent"] = manifest["inventory_parent"]
    return result


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive-id", required=True,
                        help="complete operational source archive whose target window has closed")
    parser.add_argument("--execute", action="store_true",
                        help="query NASA CMR and write an immutable local inventory")
    parser.add_argument("--download", action="store_true",
                        help="also download raw LAADS files; requires --execute and an Earthdata token")
    parser.add_argument("--max-total-bytes", type=int, default=DEFAULT_MAX_TOTAL_BYTES,
                        help="maximum total raw download size (default: 10 GiB)")
    return parser


def main() -> int:
    args = _parser().parse_args()
    try:
        if args.download and not args.execute:
            raise ValueError("viirs_download_requires_execute")
        result = (execute(args.archive_id, download=args.download,
                          max_total_bytes=args.max_total_bytes)
                  if args.execute else create_plan(args.archive_id))
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 2 if result.get("status") == "partial" else 0
    except Exception as error:
        print(json.dumps({"status": "failed", "error": f"{type(error).__name__}:{str(error)[:160]}",
                          "network_requests_may_have_occurred": bool(args.execute),
                          "labels_assigned": False, "training_ready": False},
                         ensure_ascii=False, indent=2))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
