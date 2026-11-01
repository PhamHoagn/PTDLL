"""Build a versioned 2022–2025 forest-hotspot Gold dataset.

This pipeline is isolated from the legacy land-only wildfire experiment. It writes
all downloaded inputs and outputs under data/wildfire_risk/<run_id>/ and never
changes existing Bronze/Silver/Gold runs.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import re
import time
import unicodedata
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import requests
from dotenv import dotenv_values
from pyproj import Transformer
from rasterio.mask import mask as raster_mask
from sklearn.neighbors import KDTree
from shapely.geometry import Point, box, mapping
from shapely.ops import transform as transform_geometry, unary_union


ROOT = Path(__file__).resolve().parent
START_DAY = pd.Timestamp("2022-01-01", tz="UTC")
END_DAY = pd.Timestamp("2025-12-31", tz="UTC")
TARGET_DATA_END_DAY = END_DAY
FIRE_FETCH_START_DAY = START_DAY - pd.Timedelta(7, unit="D")
GRID_SIZE_M = 5_000
GRID_CRS = "EPSG:6933"
GRID_ORIGIN_X_M = 0.0
GRID_ORIGIN_Y_M = 0.0
FOREST_THRESHOLD = 0.20
FOREST_CLASS = 10  # ESA WorldCover: tree cover.
FOREST_RELEASE_DATE = pd.Timestamp("2022-10-28", tz="UTC")
FOREST_RELEASE_URL = "https://esa-worldcover.org/en/about/about"
FIRMS_PRODUCT = "VIIRS_NOAA20_SP"
FEATURE_VERSION = "wildfire_features_v1"
LABEL_VERSION = "firms_noaa20_sp_forest_24h_v1"
NEIGHBOR_RADIUS_M = 10_000
LABEL_SETTLE_DAYS_APPROX = 150
WEATHER_POINT_LIMIT = 46  # Conservative for API hourly quotas if multi-location requests are billed per location.
WEATHER_MODEL = "era5"
WEATHER_DAILY = (
    "temperature_2m_mean,temperature_2m_max,temperature_2m_min,"
    "relative_humidity_2m_mean,relative_humidity_2m_min,precipitation_sum,"
    "wind_speed_10m_mean,wind_speed_10m_max"
)
WEATHER_COLUMNS = {
    "temperature_2m_mean": "temperature_2m_mean_c",
    "temperature_2m_max": "temperature_2m_max_c",
    "temperature_2m_min": "temperature_2m_min_c",
    "relative_humidity_2m_mean": "relative_humidity_2m_mean_pct",
    "relative_humidity_2m_min": "relative_humidity_2m_min_pct",
    "precipitation_sum": "precipitation_sum_mm",
    "wind_speed_10m_mean": "wind_speed_10m_mean_ms",
    "wind_speed_10m_max": "wind_speed_10m_max_ms",
}
WEATHER_FEATURES = [
    "weather_temperature_mean_24h_c", "weather_temperature_max_24h_c",
    "weather_temperature_min_24h_c", "weather_humidity_mean_24h_pct",
    "weather_humidity_min_24h_pct", "weather_precipitation_24h_mm",
    "weather_wind_mean_24h_ms", "weather_wind_max_24h_ms",
    "weather_temperature_mean_7d_c", "weather_humidity_mean_7d_pct",
    "weather_temperature_max_7d_c", "weather_temperature_min_7d_c",
    "weather_humidity_min_7d_pct", "weather_precipitation_7d_sum_mm",
    "weather_wind_mean_7d_ms", "weather_wind_max_7d_ms",
]
FIRE_HISTORY_FEATURES = [
    "detection_count_1d", "detection_count_7d", "neighbor_detection_count_7d",
    "max_frp_7d", "max_frp_7d_missing", "fire_active_days_prev_7d",
]
FIRE_HISTORY_REQUIRED_FEATURES = [
    "detection_count_1d", "detection_count_7d", "neighbor_detection_count_7d",
    "max_frp_7d_missing", "fire_active_days_prev_7d",
]
PROVINCES = {
    "daklak": "Dak Lak",
    "daknong": "Dak Nong",
    "gialai": "Gia Lai",
    "kontum": "Kon Tum",
    "lamdong": "Lam Dong",
}
GADM_URL = "https://geodata.ucdavis.edu/gadm/gadm4.1/json/gadm41_VNM_1.json.zip"
WORLDCOVER_ROOT = "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map"
OPEN_METEO_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_ELEVATION = "https://api.open-meteo.com/v1/elevation"
UTC = timezone.utc
OFFLINE_ONLY = False
RESERVED_WINDOWS_NAMES = {
    "CON", "PRN", "AUX", "NUL", *(f"COM{index}" for index in range(1, 10)),
    *(f"LPT{index}" for index in range(1, 10)),
}


def safe_source_run_ids(value: str | None) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, str) or not value:
        raise ValueError("invalid_reuse_source_run_id")
    source_ids = [part.strip() for part in value.split(",")]
    if any(not source_id for source_id in source_ids):
        raise ValueError("invalid_reuse_source_run_id")
    for source_id in source_ids:
        stem = source_id.split(".", 1)[0].upper()
        if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", source_id)
                or source_id.endswith((".", " ")) or stem in RESERVED_WINDOWS_NAMES):
            raise ValueError("invalid_reuse_source_run_id")
    if len({source_id.casefold() for source_id in source_ids}) != len(source_ids):
        raise ValueError("duplicate_reuse_source_run_id")
    return source_ids


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def save_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def request_fingerprint(url: str, params: dict) -> str:
    canonical = json.dumps({"url": url, "params": params}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def verified_request_cache(source_dirs: list[Path] | None, group: str,
                           filename: str, fingerprint: str) -> tuple[Path, dict] | None:
    for folder in source_dirs or []:
        candidate = folder / "bronze" / group / filename
        sidecar = candidate.with_suffix(".request.json")
        if not candidate.exists() or not sidecar.exists():
            continue
        metadata = json.loads(sidecar.read_text(encoding="utf-8"))
        if (metadata.get("request_fingerprint") == fingerprint
                and metadata.get("sha256") == sha256_file(candidate)):
            return candidate, metadata
    return None


def verified_silver_request_cache(source_dirs: list[Path] | None, filename: str,
                                  fingerprint: str) -> tuple[Path, dict] | None:
    for folder in source_dirs or []:
        candidate = folder / "silver" / filename
        sidecar = candidate.with_suffix(".request.json")
        if not candidate.exists() or not sidecar.exists():
            continue
        metadata = json.loads(sidecar.read_text(encoding="utf-8"))
        if (metadata.get("request_fingerprint") == fingerprint
                and metadata.get("sha256") == sha256_file(candidate)):
            return candidate, metadata
    return None


def save_request_cache(path: Path, body: bytes, url: str, params: dict,
                       fingerprint: str) -> dict:
    metadata = {"source_url": url, "request_parameters": params,
                "request_fingerprint": fingerprint,
                "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body),
                "retrieved_at_utc": datetime.now(UTC).isoformat()}
    save_json(path.with_suffix(".request.json"), metadata)
    return metadata


def clean_name(value: str) -> str:
    value = value.replace("Đ", "D").replace("đ", "d")
    value = unicodedata.normalize("NFKD", value)
    value = "".join(char for char in value if not unicodedata.combining(char))
    return re.sub(r"[^a-z]", "", value.lower())


def fetch_bytes(url: str, params: dict | None = None, timeout: int = 180) -> bytes:
    if OFFLINE_ONLY:
        raise RuntimeError("offline_only_cache_miss_network_disabled")
    last_error_type = "unknown"
    for attempt in range(4):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            if response.status_code == 429 or response.status_code >= 500:
                last_error_type = f"http_{response.status_code}"
                if response.status_code == 429:
                    if attempt >= 1:
                        raise RuntimeError("source_http_429_retry_exhausted")
                    retry_after = response.headers.get("Retry-After", "60")
                    try:
                        wait_seconds = max(1, min(60, int(retry_after)))
                    except ValueError:
                        wait_seconds = 60
                    time.sleep(wait_seconds)
                else:
                    time.sleep(1.5 * (attempt + 1))
                continue
            if response.status_code >= 400:
                raise RuntimeError(f"source_http_{response.status_code}")
            return response.content
        except (requests.Timeout, requests.ConnectionError) as error:
            last_error_type = type(error).__name__
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"source_download_failed_{last_error_type}")


def save_bytes_atomic(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    temporary.write_bytes(body)
    temporary.replace(path)


def write_download(url: str, path: Path, params: dict | None = None, timeout: int = 180) -> dict:
    body = fetch_bytes(url, params, timeout)
    save_bytes_atomic(path, body)
    return {"name": str(path.relative_to(ROOT)), "sha256": hashlib.sha256(body).hexdigest(),
            "bytes": len(body), "source_url": url, "retrieved_at_utc": datetime.now(UTC).isoformat()}


def load_region(run_dir: Path, source_dirs: list[Path] | None = None) -> tuple[gpd.GeoDataFrame, object, dict]:
    path = run_dir / "bronze" / "gadm41_VNM_1.json.zip"
    fingerprint = request_fingerprint(GADM_URL, {})
    cached = verified_request_cache(source_dirs, "", path.name, fingerprint)
    if cached:
        source_zip, request_meta = cached
        body = source_zip.read_bytes()
        reused_dir = next(folder for folder in source_dirs or []
                          if source_zip.is_relative_to(folder))
        reused = True
    else:
        body = fetch_bytes(GADM_URL)
        save_bytes_atomic(path, body)
        request_meta = save_request_cache(path, body, GADM_URL, {}, fingerprint)
        reused_dir = None
        reused = False
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        json_names = [name for name in archive.namelist() if name.lower().endswith(".json")]
        if len(json_names) != 1:
            raise ValueError("unexpected_gadm_archive_contents")
        json_path = run_dir / "bronze" / "gadm41_VNM_1.json"
        save_bytes_atomic(json_path, archive.read(json_names[0]))
    path = source_zip if reused else path
    boundaries = gpd.read_file(json_path)
    if "NAME_1" not in boundaries or "geometry" not in boundaries:
        raise ValueError("gadm_adm1_schema_missing")
    boundaries["name_key"] = boundaries["NAME_1"].map(clean_name)
    selected = boundaries.loc[boundaries.name_key.isin(PROVINCES)].copy()
    found = set(selected.name_key)
    if found != set(PROVINCES) or len(selected) != 5:
        raise ValueError(f"gadm_expected_five_provinces_found_{sorted(found)}")
    selected["province_name"] = selected.name_key.map(PROVINCES)
    selected = selected.to_crs("EPSG:4326")
    region = unary_union(selected.geometry.tolist())
    if region.is_empty or not region.is_valid:
        raise ValueError("invalid_tay_nguyen_region_geometry")
    selected["boundary_source"] = "GADM 4.1 ADM1; academic/non-commercial use"
    selected["boundary_version"] = "gadm41_VNM_1"
    meta = {
        "source_url": GADM_URL,
        "version": "GADM 4.1",
        "license": "Academic and other non-commercial use; redistribution/commercial use requires permission",
        "raw_zip": str(path.relative_to(ROOT)),
        "raw_zip_sha256": request_meta["sha256"],
        "request_fingerprint": fingerprint,
        "request_sidecar": str(path.with_suffix(".request.json").relative_to(ROOT)),
        "request_sidecar_sha256": sha256_file(path.with_suffix(".request.json")),
        "provinces": sorted(selected.province_name.tolist()),
        "retrieved_at_utc": request_meta.get("retrieved_at_utc"),
        "reused_from_run_id": reused_dir.name if reused_dir else None,
    }
    selected[["province_name", "boundary_source", "boundary_version", "geometry"]].to_parquet(
        run_dir / "silver" / "study_provinces.parquet", index=False
    )
    return selected, region, meta


def make_grid(region: object) -> tuple[gpd.GeoDataFrame, list[dict], object]:
    transformer_fwd = Transformer.from_crs("EPSG:4326", GRID_CRS, always_xy=True)
    transformer_inv = Transformer.from_crs(GRID_CRS, "EPSG:4326", always_xy=True)
    region_m = transform_geometry(transformer_fwd.transform, region)
    min_x, min_y, max_x, max_y = region_m.bounds
    ix_min = math.floor((min_x - GRID_ORIGIN_X_M) / GRID_SIZE_M)
    iy_min = math.floor((min_y - GRID_ORIGIN_Y_M) / GRID_SIZE_M)
    ix_max = math.floor((np.nextafter(max_x, -np.inf) - GRID_ORIGIN_X_M) / GRID_SIZE_M)
    iy_max = math.floor((np.nextafter(max_y, -np.inf) - GRID_ORIGIN_Y_M) / GRID_SIZE_M)
    rows = []
    for ix in range(ix_min, ix_max + 1):
        for iy in range(iy_min, iy_max + 1):
            x0 = GRID_ORIGIN_X_M + ix * GRID_SIZE_M
            y0 = GRID_ORIGIN_Y_M + iy * GRID_SIZE_M
            full_cell = box(x0, y0, x0 + GRID_SIZE_M, y0 + GRID_SIZE_M)
            clipped = full_cell.intersection(region_m)
            if clipped.is_empty or clipped.area <= 0:
                continue
            centroid = full_cell.centroid
            lon, lat = transformer_inv.transform(centroid.x, centroid.y)
            rows.append({
                "grid_id": f"tg5k_{ix}_{iy}",
                "grid_version": "tay_nguyen_5km_epsg6933_v1",
                "ix": ix,
                "iy": iy,
                "cell_area_km2": GRID_SIZE_M * GRID_SIZE_M / 1_000_000,
                "grid_origin_x_m": GRID_ORIGIN_X_M,
                "grid_origin_y_m": GRID_ORIGIN_Y_M,
                "region_area_km2": clipped.area / 1_000_000,
                "region_fraction": clipped.area / full_cell.area,
                "center_lon": lon,
                "center_lat": lat,
                "geometry": full_cell,
                "region_geometry_m": clipped,
                "region_geometry_wgs84": transform_geometry(transformer_inv.transform, clipped),
            })
    if not rows:
        raise ValueError("empty_grid_for_study_region")
    grid = gpd.GeoDataFrame(rows, geometry="geometry", crs=GRID_CRS)
    grid["spatial_resolution_m"] = GRID_SIZE_M
    return grid, rows, region_m


def tile_code(value: int, positive: str, negative: str, width: int) -> str:
    return f"{positive if value >= 0 else negative}{abs(value):0{width}d}"


def worldcover_tile_codes(bounds: tuple[float, float, float, float]) -> list[str]:
    min_lon, min_lat, max_lon, max_lat = bounds
    lon_starts = range(math.floor(min_lon / 3) * 3, math.ceil(max_lon / 3) * 3, 3)
    lat_starts = range(math.floor(min_lat / 3) * 3, math.ceil(max_lat / 3) * 3, 3)
    return [tile_code(lat, "N", "S", 2) + tile_code(lon, "E", "W", 3)
            for lat in lat_starts for lon in lon_starts]


def download_worldcover(run_dir: Path, region: object, source_dirs: list[Path] | None = None) -> tuple[dict[str, Path], list[dict]]:
    west, south, east, north = region.bounds
    tiles = {}
    manifests = []
    for code in worldcover_tile_codes((west, south, east, north)):
        name = f"ESA_WorldCover_10m_2021_v200_{code}_Map.tif"
        url = f"{WORLDCOVER_ROOT}/{name}"
        path = run_dir / "bronze" / "worldcover" / name
        fingerprint = request_fingerprint(url, {})
        cached = verified_request_cache(source_dirs, "worldcover", name, fingerprint)
        if cached:
            path, request_meta = cached
            source_dir = next(folder for folder in source_dirs or []
                              if path.is_relative_to(folder))
            manifests.append({"name": str(path.relative_to(ROOT)), "sha256": request_meta["sha256"],
                              "bytes": request_meta["bytes"], "source_url": url,
                              "request_fingerprint": fingerprint,
                              "request_sidecar": str(path.with_suffix(".request.json").relative_to(ROOT)),
                              "request_sidecar_sha256": sha256_file(path.with_suffix(".request.json")),
                              "retrieved_at_utc": request_meta.get("retrieved_at_utc"),
                              "reused_from_run_id": source_dir.name})
        else:
            manifest_item = write_download(url, path, timeout=300)
            request_meta = save_request_cache(path, path.read_bytes(), url, {}, fingerprint)
            manifests.append(manifest_item | {
                "request_fingerprint": fingerprint,
                "request_sidecar": str(path.with_suffix(".request.json").relative_to(ROOT)),
                "request_sidecar_sha256": sha256_file(path.with_suffix(".request.json")),
            })
        tiles[code] = path
        print(f"WorldCover tile {code} saved ({path.stat().st_size:,} bytes)", flush=True)
    return tiles, manifests


def forest_fraction(grid_rows: list[dict], tile_paths: dict[str, Path]) -> list[dict]:
    datasets = []
    for code, path in tile_paths.items():
        dataset = rasterio.open(path)
        if dataset.crs is None or dataset.count < 1:
            raise ValueError(f"invalid_worldcover_raster_{code}")
        if not dataset.crs.to_epsg() == 4326:
            raise ValueError(f"unexpected_worldcover_crs_{code}")
        datasets.append((code, dataset, box(*dataset.bounds)))
    try:
        result = []
        for i, cell in enumerate(grid_rows, start=1):
            geom = cell["region_geometry_wgs84"]
            valid_pixels = 0
            forest_pixels = 0
            for code, dataset, tile_bounds in datasets:
                piece = geom.intersection(tile_bounds)
                if piece.is_empty or piece.area <= 0:
                    continue
                values, _ = raster_mask(dataset, [mapping(piece)], crop=True, filled=False,
                                        all_touched=False, indexes=1)
                band = values if values.ndim == 2 else values[0]
                valid = ~np.ma.getmaskarray(band)
                raw = np.asarray(band.data)
                valid_pixels += int(valid.sum())
                forest_pixels += int(((raw == FOREST_CLASS) & valid).sum())
            result.append({
                "grid_id": cell["grid_id"],
                "forest_fraction": forest_pixels / valid_pixels if valid_pixels else np.nan,
                "forest_valid_pixels": valid_pixels,
                "forest_treecover_pixels": forest_pixels,
                "forest_coverage_status": "valid_pixels" if valid_pixels else "no_valid_classified_pixel",
                "forest_source": "ESA WorldCover 2021 v200",
                "forest_class": FOREST_CLASS,
                "forest_reference_year": 2021,
                "forest_mask_temporal_mode": "retrospective_static_2021",
                "forest_release_at_utc": None,
            })
            if i % 100 == 0 or i == len(grid_rows):
                print(f"Forest fraction {i}/{len(grid_rows)} grid cells", flush=True)
        return result
    finally:
        for _, dataset, _ in datasets:
            dataset.close()


def create_weather_points(region_bounds: tuple[float, float, float, float], region: object,
                          grid_rows: list[dict]) -> list[dict]:
    west, south, east, north = region_bounds
    step = 0.25
    lat_start = math.floor(south / step) * step + step / 2
    lon_start = math.floor(west / step) * step + step / 2
    points = []
    lat = lat_start
    while lat <= north:
        lon = lon_start
        while lon <= east:
            if region.covers(Point(lon, lat)):
                points.append({"weather_grid_id": f"era5_{lat:.3f}_{lon:.3f}",
                               "requested_lat": round(lat, 5), "requested_lon": round(lon, 5)})
            lon += step
        lat += step
    if not points:
        raise ValueError("empty_weather_grid")
    if len(points) <= WEATHER_POINT_LIMIT:
        return points
    transformer = Transformer.from_crs("EPSG:4326", GRID_CRS, always_xy=True)
    candidate_xy = np.array([transformer.transform(item["requested_lon"], item["requested_lat"])
                             for item in points], dtype=float)
    cell_centers_xy = np.array([
        [GRID_ORIGIN_X_M + row["ix"] * GRID_SIZE_M + GRID_SIZE_M / 2,
         GRID_ORIGIN_Y_M + row["iy"] * GRID_SIZE_M + GRID_SIZE_M / 2]
        for row in grid_rows
    ], dtype=float)
    cell_candidate_distances = np.sqrt(
        ((cell_centers_xy[:, None, :] - candidate_xy[None, :, :]) ** 2).sum(axis=2)
    )
    region_centroid = region.centroid
    centroid_xy = np.asarray(transformer.transform(region_centroid.x, region_centroid.y), dtype=float)
    selected = [int(np.linalg.norm(candidate_xy - centroid_xy, axis=1).argmin())]
    while len(selected) < WEATHER_POINT_LIMIT:
        current_nearest = cell_candidate_distances[:, selected].min(axis=1)
        improvement = np.maximum(0, current_nearest[:, None] - cell_candidate_distances)
        scores = improvement.sum(axis=0)
        scores[selected] = -1
        selected.append(int(scores.argmax()))
    return [points[index] for index in selected]


def collect_weather(run_dir: Path, points: list[dict], source_dirs: list[Path] | None = None) -> tuple[pd.DataFrame, list[dict]]:
    start = (START_DAY - pd.Timedelta(7, unit="D")).date().isoformat()
    end = END_DAY.date().isoformat()
    records = []
    manifests = []
    batch_size = 100
    for offset in range(0, len(points), batch_size):
        chunk = points[offset:offset + batch_size]
        params = {
            "latitude": ",".join(str(item["requested_lat"]) for item in chunk),
            "longitude": ",".join(str(item["requested_lon"]) for item in chunk),
            "start_date": start,
            "end_date": end,
            "models": WEATHER_MODEL,
            "daily": WEATHER_DAILY,
            "timezone": "UTC",
            "temperature_unit": "celsius",
            "precipitation_unit": "mm",
            "wind_speed_unit": "ms",
            "cell_selection": "nearest",
            "elevation": ",".join("nan" for _ in chunk),
        }
        batch_id = offset // batch_size
        raw_path = run_dir / "bronze" / "weather" / f"era5_daily_{batch_id:03d}.json"
        fingerprint = request_fingerprint(OPEN_METEO_ARCHIVE, params)
        reusable = verified_request_cache(source_dirs, "weather", raw_path.name, fingerprint)
        if reusable:
            raw_path, request_meta = reusable
            body = raw_path.read_bytes()
            source_dir = next(folder for folder in source_dirs or []
                              if raw_path.is_relative_to(folder))
            reused = True
        else:
            body = fetch_bytes(OPEN_METEO_ARCHIVE, params, timeout=240)
            save_bytes_atomic(raw_path, body)
            request_meta = save_request_cache(raw_path, body, OPEN_METEO_ARCHIVE,
                                              params, fingerprint)
            source_dir = None
            reused = False
        payload = json.loads(body)
        items = payload if isinstance(payload, list) else [payload]
        if len(items) != len(chunk):
            raise ValueError(f"open_meteo_location_count_mismatch_batch_{batch_id}")
        manifests.append({"name": str(raw_path.relative_to(ROOT)),
                          "sha256": hashlib.sha256(body).hexdigest(),
                          "bytes": len(body), "source_url": OPEN_METEO_ARCHIVE,
                          "model": WEATHER_MODEL, "daily_variables": WEATHER_DAILY,
                          "start_date": start, "end_date": end,
                          "retrieved_at_utc": (datetime.fromtimestamp(raw_path.stat().st_mtime, UTC).isoformat()
                                               if reused else datetime.now(UTC).isoformat()),
                          "location_count": len(chunk),
                          "request_fingerprint": fingerprint,
                          "request_sidecar": str(raw_path.with_suffix(".request.json").relative_to(ROOT)),
                          "request_parameters": params,
                          "request_sidecar_sha256": sha256_file(raw_path.with_suffix(".request.json")),
                          "request_metadata_sha256": request_meta.get("sha256"),
                          "reused_from_run_id": source_dir.name if reused and source_dir else None})
        for source, requested in zip(items, chunk):
            if source.get("error"):
                raise ValueError("open_meteo_error_" + str(source.get("reason", "unknown"))[:100])
            daily = source.get("daily", {})
            times = daily.get("time", [])
            if not times:
                raise ValueError("open_meteo_daily_data_missing")
            returned_lat = float(source.get("latitude", requested["requested_lat"]))
            returned_lon = float(source.get("longitude", requested["requested_lon"]))
            elevation = source.get("elevation")
            for j, day in enumerate(times):
                row = {"weather_grid_id": requested["weather_grid_id"],
                       "requested_lat": requested["requested_lat"],
                       "requested_lon": requested["requested_lon"],
                       "source_grid_lat": returned_lat,
                       "source_grid_lon": returned_lon,
                       "source_elevation_m": elevation,
                       "valid_date": pd.Timestamp(day)}
                for source_col, target_col in WEATHER_COLUMNS.items():
                    values = daily.get(source_col)
                    row[target_col] = values[j] if values and j < len(values) else None
                records.append(row)
        print(f"ERA5 weather locations {min(offset + len(chunk), len(points))}/{len(points)}"
              f"{' (reused)' if reused else ''}", flush=True)
        if not reused:
            time.sleep(1)
    weather = pd.DataFrame(records)
    if weather.empty or weather.duplicated(["weather_grid_id", "valid_date"]).any():
        raise ValueError("weather_daily_rows_empty_or_duplicated")
    return weather, manifests


def weather_features(weather: pd.DataFrame) -> pd.DataFrame:
    origins = pd.date_range(START_DAY, END_DAY, freq="D", tz="UTC")
    full_dates = pd.date_range(START_DAY - pd.Timedelta(7, unit="D"), END_DAY, freq="D", tz="UTC")
    output = []
    values = list(WEATHER_COLUMNS.values())
    for weather_id, group in weather.groupby("weather_grid_id", sort=False):
        group = group.copy()
        group["valid_date"] = pd.to_datetime(group["valid_date"], utc=True)
        indexed = group.set_index("valid_date").reindex(full_dates)
        for name in values:
            indexed[name] = pd.to_numeric(indexed[name], errors="coerce")
        data = pd.DataFrame(index=full_dates)
        data["weather_grid_id"] = weather_id
        availability = indexed[values].notna().astype("int8")
        data["weather_coverage_24h_pct"] = availability.sum(axis=1).shift(1) / len(values) * 100
        coverage_7d_values = availability.rolling(7, min_periods=7).sum().shift(1)
        data["weather_coverage_7d_pct"] = coverage_7d_values.sum(axis=1) / (7 * len(values)) * 100
        data["weather_coverage_pct"] = data[["weather_coverage_24h_pct", "weather_coverage_7d_pct"]].min(axis=1)
        data["weather_ready"] = (data.weather_coverage_24h_pct.ge(90)
                                 & data.weather_coverage_7d_pct.ge(90))
        mappings = {
            "temperature_2m_mean_c": ("weather_temperature_mean_24h_c", "weather_temperature_mean_7d_c", "mean"),
            "temperature_2m_max_c": ("weather_temperature_max_24h_c", "weather_temperature_max_7d_c", "max"),
            "temperature_2m_min_c": ("weather_temperature_min_24h_c", "weather_temperature_min_7d_c", "min"),
            "relative_humidity_2m_mean_pct": ("weather_humidity_mean_24h_pct", "weather_humidity_mean_7d_pct", "mean"),
            "relative_humidity_2m_min_pct": ("weather_humidity_min_24h_pct", "weather_humidity_min_7d_pct", "min"),
            "precipitation_sum_mm": ("weather_precipitation_24h_mm", "weather_precipitation_7d_sum_mm", "sum"),
            "wind_speed_10m_mean_ms": ("weather_wind_mean_24h_ms", "weather_wind_mean_7d_ms", "mean"),
            "wind_speed_10m_max_ms": ("weather_wind_max_24h_ms", "weather_wind_max_7d_ms", "max"),
        }
        for name, (feature_24h, feature_7d, aggregate) in mappings.items():
            series = indexed[name]
            data[feature_24h] = series.shift(1)
            rolled = series.rolling(7, min_periods=7)
            if aggregate == "mean":
                data[feature_7d] = rolled.mean().shift(1)
            elif aggregate == "sum":
                data[feature_7d] = rolled.sum().shift(1)
            elif aggregate == "max":
                data[feature_7d] = rolled.max().shift(1)
            else:
                data[feature_7d] = rolled.min().shift(1)
        data["weather_valid_end_utc"] = data.index - pd.Timedelta(1, unit="D")
        data["weather_mode"] = "retrospective_assumed"
        data["weather_source"] = "Open-Meteo Historical Weather API / ERA5"
        data["weather_operational_usable"] = False
        data = data.loc[origins]
        output.append(data.reset_index(names="issue_time_utc"))
    return pd.concat(output, ignore_index=True)


def collect_terrain(run_dir: Path, grid_rows: list[dict], source_dirs: list[Path] | None = None) -> tuple[pd.DataFrame, list[dict]]:
    to_geo = Transformer.from_crs(GRID_CRS, "EPSG:4326", always_xy=True)
    request_points = []
    for cell in grid_rows:
        x = GRID_ORIGIN_X_M + cell["ix"] * GRID_SIZE_M + GRID_SIZE_M / 2
        y = GRID_ORIGIN_Y_M + cell["iy"] * GRID_SIZE_M + GRID_SIZE_M / 2
        coords = [(x, y), (x + 2_000, y), (x - 2_000, y), (x, y + 2_000), (x, y - 2_000)]
        for pos, (easting, northing) in enumerate(coords):
            lon, lat = to_geo.transform(easting, northing)
            request_points.append({"grid_id": cell["grid_id"], "position": pos,
                                   "latitude": lat, "longitude": lon})
    samples = []
    manifests = []
    chunks = [(batch_id, offset, request_points[offset:offset + 100])
              for batch_id, offset in enumerate(range(0, len(request_points), 100))]

    def assemble_terrain(sample_records: list[dict], source_name: str) -> pd.DataFrame:
        sample_frame = pd.DataFrame(sample_records)
        results = []
        for grid_id, group in sample_frame.groupby("grid_id"):
            levels = group.set_index("position").elevation_m
            if len(levels) != 5 or levels.isna().any():
                raise ValueError(f"terrain_samples_incomplete_{grid_id}")
            grad_east = (float(levels[1]) - float(levels[2])) / 4_000
            grad_north = (float(levels[3]) - float(levels[4])) / 4_000
            results.append({"grid_id": grid_id, "elevation_center_m": float(levels[0]),
                            "slope_estimate_deg": math.degrees(math.atan(math.hypot(grad_east, grad_north))),
                            "terrain_source": source_name,
                            "terrain_method": "central-difference gradient from 4 km east/west/north/south samples"})
        terrain = pd.DataFrame(results)
        if len(terrain) != len(grid_rows) or terrain.grid_id.duplicated().any():
            raise ValueError("terrain_grid_sample_coverage_mismatch")
        return terrain

    # Prefer the verified local GLO-90 source tiles when a run has already staged them.
    # This avoids exhausting the public elevation API quota and preserves reproducible inputs.
    dem_tiles = []
    seen_dem_hashes = set()
    for source_dir in [run_dir, *(source_dirs or [])]:
        tile_dir = source_dir / "bronze" / "terrain" / "dem_elevation"
        for path in sorted(tile_dir.glob("*.tif")):
            sidecar = path.with_suffix(".request.json")
            if not sidecar.exists():
                continue
            metadata = json.loads(sidecar.read_text(encoding="utf-8"))
            object_key = metadata.get("object_key", "")
            if (not object_key.lower().endswith("_dem.tif")
                    or "/auxfiles/" in object_key.lower()
                    or (metadata.get("dataset_layer") or "").lower().startswith("edm")):
                raise ValueError(f"terrain_dem_source_layer_invalid_{path.name}")
            actual_sha256 = sha256_file(path)
            if metadata.get("sha256") != actual_sha256:
                raise ValueError(f"terrain_dem_checksum_mismatch_{path.name}")
            if actual_sha256 in seen_dem_hashes:
                continue
            with rasterio.open(path) as dataset:
                if dataset.crs is None or dataset.crs.to_epsg() != 4326:
                    raise ValueError(f"terrain_dem_crs_invalid_{path.name}")
                bounds = dataset.bounds
            dem_tiles.append({"path": path, "sidecar": sidecar, "metadata": metadata,
                              "sha256": actual_sha256, "bounds": bounds,
                              "source_dir": source_dir})
            seen_dem_hashes.add(actual_sha256)

    if dem_tiles:
        points_by_tile: dict[int, list[dict]] = {}
        for point in request_points:
            matching = [index for index, tile in enumerate(dem_tiles)
                        if tile["bounds"].left - 1e-6 <= point["longitude"] <= tile["bounds"].right + 1e-6
                        and tile["bounds"].bottom - 1e-6 <= point["latitude"] <= tile["bounds"].top + 1e-6]
            if not matching:
                raise ValueError(f"terrain_dem_tile_missing_for_sample_{point['grid_id']}_{point['position']}")
            points_by_tile.setdefault(matching[0], []).append(point)

        for index, points in points_by_tile.items():
            tile = dem_tiles[index]
            with rasterio.open(tile["path"]) as dataset:
                coords = [(point["longitude"], point["latitude"]) for point in points]
                values = list(dataset.sample(coords, indexes=1, masked=True))
            if len(values) != len(points):
                raise ValueError(f"terrain_dem_sample_count_mismatch_{tile['path'].name}")
            for point, value in zip(points, values):
                elevation = value[0]
                if np.ma.is_masked(elevation) or not np.isfinite(float(elevation)):
                    raise ValueError(f"terrain_dem_nodata_{point['grid_id']}_{point['position']}")
                samples.append({**point, "elevation_m": float(elevation)})
            metadata = tile["metadata"]
            manifests.append({"name": str(tile["path"].relative_to(ROOT)),
                              "provider": "copernicus_dem_glo90_aws",
                              "tile": metadata.get("tile"),
                              "sha256": tile["sha256"], "bytes": tile["path"].stat().st_size,
                              "source_url": metadata.get("source_url"),
                              "object_key": metadata.get("object_key"),
                              "request_sidecar": str(tile["sidecar"].relative_to(ROOT)),
                              "request_sidecar_sha256": sha256_file(tile["sidecar"]),
                              "sample_count": len(points),
                              "retrieved_at_utc": metadata.get("retrieved_at_utc"),
                              "attribution": metadata.get("attribution"),
                              "reused_from_run_id": (tile["source_dir"].name
                                                      if tile["source_dir"] != run_dir else None)})
        terrain = assemble_terrain(samples, "Copernicus DEM GLO-90 public AWS tiles")
        return terrain, manifests

    def fetch_terrain_chunk(batch_id: int, offset: int, chunk: list[dict]) -> tuple[list[dict], dict, bool]:
        params = {
            "latitude": ",".join(f"{row['latitude']:.6f}" for row in chunk),
            "longitude": ",".join(f"{row['longitude']:.6f}" for row in chunk),
        }
        raw_path = run_dir / "bronze" / "terrain" / f"elevation_{batch_id:03d}.json"
        fingerprint = request_fingerprint(OPEN_METEO_ELEVATION, params)
        reusable = verified_request_cache(source_dirs, "terrain", raw_path.name, fingerprint)
        if reusable:
            raw_path, request_meta = reusable
            body = raw_path.read_bytes()
            source_dir = next(folder for folder in source_dirs or []
                              if raw_path.is_relative_to(folder))
            reused = True
        else:
            body = fetch_bytes(OPEN_METEO_ELEVATION, params, timeout=90)
            save_bytes_atomic(raw_path, body)
            request_meta = save_request_cache(raw_path, body, OPEN_METEO_ELEVATION,
                                              params, fingerprint)
            source_dir = None
            reused = False
        payload = json.loads(body)
        elevations = payload.get("elevation", [])
        if len(elevations) != len(chunk):
            raise ValueError(f"elevation_sample_count_mismatch_batch_{batch_id}")
        chunk_samples = [{**sample, "elevation_m": elevation}
                         for sample, elevation in zip(chunk, elevations)]
        chunk_manifest = {"name": str(raw_path.relative_to(ROOT)),
                          "provider": "open_meteo_elevation_api",
                          "batch_id": batch_id,
                          "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body),
                          "source_url": OPEN_METEO_ELEVATION,
                          "request_fingerprint": fingerprint,
                          "request_sidecar": str(raw_path.with_suffix(".request.json").relative_to(ROOT)),
                          "request_parameters": params,
                          "request_sidecar_sha256": sha256_file(raw_path.with_suffix(".request.json")),
                          "request_metadata_sha256": request_meta.get("sha256"),
                          "retrieved_at_utc": (datetime.fromtimestamp(raw_path.stat().st_mtime, UTC).isoformat()
                                               if reused else datetime.now(UTC).isoformat()),
                          "sample_count": len(chunk),
                          "reused_from_run_id": source_dir.name if reused and source_dir else None}
        if not reused:
            time.sleep(1)
        return chunk_samples, chunk_manifest, reused

    completed_sample_count = 0
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(fetch_terrain_chunk, batch_id, offset, chunk)
                   for batch_id, offset, chunk in chunks]
        for future in as_completed(futures):
            chunk_samples, chunk_manifest, reused = future.result()
            samples.extend(chunk_samples)
            manifests.append(chunk_manifest)
            completed_sample_count += len(chunk_samples)
            print(f"Terrain samples {completed_sample_count}/{len(request_points)}"
                  f"{' (cached batches included)' if reused else ''}", flush=True)
    manifests.sort(key=lambda item: item["batch_id"])
    return assemble_terrain(samples, "Copernicus DEM GLO-90 via Open-Meteo Elevation API"), manifests


def firms_availability(run_dir: Path, map_key: str,
                       source_dirs: list[Path] | None = None) -> dict[str, dict]:
    for source_dir in source_dirs or []:
        coverage_path = source_dir / "bronze" / "firms_coverage.json"
        response_path = source_dir / "bronze" / "firms" / "data_availability.csv"
        if not coverage_path.exists() or not response_path.exists():
            continue
        prior_coverage = json.loads(coverage_path.read_text(encoding="utf-8"))
        response_sha256 = sha256_file(response_path)
        if response_sha256 != prior_coverage.get("availability_response_sha256"):
            continue
        rows = list(csv.DictReader(response_path.read_text(encoding="utf-8-sig").splitlines()))
        products = {row.get("data_id", ""): row for row in rows}
        if FIRMS_PRODUCT not in products:
            continue
        return {"product": products[FIRMS_PRODUCT],
                "response_sha256": response_sha256,
                "response_file": {"name": str(response_path.relative_to(ROOT)),
                                  "sha256": response_sha256,
                                  "bytes": response_path.stat().st_size,
                                  "source_url": "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all",
                                  "reused_from_run_id": source_dir.name},
                "retrieved_at_utc": prior_coverage.get("retrieved_at_utc")}
    url = f"https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{map_key}/all"
    body = fetch_bytes(url, timeout=60)
    path = run_dir / "bronze" / "firms" / "data_availability.csv"
    save_bytes_atomic(path, body)
    rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig"))))
    result = {row.get("data_id", ""): row for row in rows}
    if FIRMS_PRODUCT not in result:
        raise ValueError("firms_standard_product_not_in_availability_response")
    return {"product": result[FIRMS_PRODUCT],
            "response_sha256": hashlib.sha256(body).hexdigest(),
            "response_file": {"name": str(path.relative_to(ROOT)),
                              "sha256": hashlib.sha256(body).hexdigest(),
                              "bytes": len(body),
                              "source_url": "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all"},
            "retrieved_at_utc": datetime.now(UTC).isoformat()}


def collect_firms(run_dir: Path, map_key: str, bbox: str,
                  source_dirs: list[Path] | None = None) -> tuple[list[dict], list[dict], dict]:
    availability = firms_availability(run_dir, map_key, source_dirs)
    product_info = availability["product"]
    start_date = FIRE_FETCH_START_DAY.date()
    end_date = TARGET_DATA_END_DAY.date()
    if str(start_date) < product_info["min_date"] or str(end_date) > product_info["max_date"]:
        raise ValueError("firms_standard_product_does_not_cover_2022_2025")
    coverage = []
    files = []
    intervals = []
    current = start_date
    while current < START_DAY.date():
        day_count = min(5, (START_DAY.date() - current).days)
        intervals.append((current, day_count, "history_only"))
        current += timedelta(days=day_count)
    current = START_DAY.date()
    while current <= end_date:
        day_count = min(5, (end_date - current).days + 1)
        intervals.append((current, day_count, "target"))
        current += timedelta(days=day_count)
    for current, day_count, interval_role in intervals:
        bbox_fingerprint = hashlib.sha256(bbox.encode("utf-8")).hexdigest()[:12]
        name = f"{FIRMS_PRODUCT}_{bbox_fingerprint}_{current.isoformat()}_{day_count}d.csv"
        output_path = run_dir / "bronze" / "firms" / name
        safe_url = "https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/VIIRS_NOAA20_SP/[BBOX]/[1-5]/[DATE]"
        request_parameters = {"product": FIRMS_PRODUCT, "bbox": bbox,
                              "start_date": current.isoformat(), "days": day_count,
                              "role": interval_role}
        fingerprint = request_fingerprint(safe_url, request_parameters)
        cached = verified_request_cache(source_dirs, "firms", name, fingerprint)
        if cached:
            path, request_meta = cached
            source_dir = next(folder for folder in source_dirs or []
                              if path.is_relative_to(folder))
        else:
            path, source_dir, request_meta = output_path, None, None
        actual_url = (f"https://firms.modaps.eosdis.nasa.gov/api/area/csv/{map_key}/"
                      f"{FIRMS_PRODUCT}/{bbox}/{day_count}/{current.isoformat()}")
        try:
            body = path.read_bytes() if cached else fetch_bytes(actual_url, timeout=180)
            if not cached:
                save_bytes_atomic(path, body)
                request_meta = save_request_cache(path, body, safe_url,
                                                  request_parameters, fingerprint)
            frame = pd.read_csv(io.BytesIO(body))
            required = {"latitude", "longitude", "acq_date", "acq_time"}
            if not required.issubset(frame.columns):
                raise ValueError("csv_schema_missing")
            expected_dates = [(current + timedelta(days=i)).isoformat() for i in range(day_count)]
            if not frame.empty and not set(frame.acq_date.astype(str)).issubset(set(expected_dates)):
                raise ValueError("unrequested_date_returned")
            west, south, east, north = map(float, bbox.split(","))
            if not frame.empty and (not frame.latitude.between(south, north).all()
                                    or not frame.longitude.between(west, east).all()):
                raise ValueError("coordinates_outside_query_bbox")
            info = {"name": str(path.relative_to(ROOT)),
                    "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body),
                    "source_url": safe_url, "query": request_parameters,
                    "request_fingerprint": fingerprint,
                    "request_sidecar": str(path.with_suffix(".request.json").relative_to(ROOT)),
                    "request_sidecar_sha256": sha256_file(path.with_suffix(".request.json")),
                    "request_metadata_sha256": request_meta.get("sha256"),
                    "record_count": len(frame),
                    "retrieved_at_utc": datetime.now(UTC).isoformat() if not cached else request_meta.get("retrieved_at_utc"),
                    "reused_from_run_id": source_dir.name if path != output_path and source_dir else None}
            files.append(info)
            for day in expected_dates:
                coverage.append({"product": FIRMS_PRODUCT, "date": day, "status": "api_complete",
                                 "source_file": name, "role": interval_role})
            print(f"FIRMS {current.isoformat()} +{day_count - 1}d: {len(frame)} detections"
                  f"{' (reused)' if cached else ''}", flush=True)
        except Exception as error:
            if (OFFLINE_ONLY and isinstance(error, RuntimeError)
                    and str(error) == "offline_only_cache_miss_network_disabled"):
                raise
            reason = "api_request_failed" if isinstance(error, requests.RequestException) else "source_validation_failed"
            expected_dates = [(current + timedelta(days=i)).isoformat() for i in range(day_count)]
            for day in expected_dates:
                coverage.append({"product": FIRMS_PRODUCT, "date": day, "status": reason,
                                 "error_type": type(error).__name__, "role": interval_role})
            print(f"FIRMS {current.isoformat()} failed ({type(error).__name__})", flush=True)
        save_json(run_dir / "bronze" / "firms_coverage.partial.json", {
            "product": FIRMS_PRODUCT, "availability": availability,
            "requested_start": str(start_date), "requested_end": str(end_date),
            "coverage": coverage, "files": files, "status": "collecting"})
        time.sleep(0.15)
    return coverage, files, availability


def firms_map_key() -> str:
    map_key = dotenv_values(ROOT / ".env").get("FIRMS_MAP_KEY")
    if not map_key and not OFFLINE_ONLY:
        raise ValueError("FIRMS_MAP_KEY_missing_from_dotenv")
    return str(map_key or "")


def parse_forest_detections(run_dir: Path, region: object, grid_rows: list[dict],
                            tile_paths: dict[str, Path], firms_files: list[dict]) -> tuple[pd.DataFrame, dict, pd.DataFrame]:
    tile_datasets = []
    for code, path in tile_paths.items():
        dataset = rasterio.open(path)
        tile_datasets.append((code, dataset, box(*dataset.bounds)))
    row_lookup = {(row["ix"], row["iy"]): row["grid_id"] for row in grid_rows}
    point_class_cache: dict[tuple[str, int, int], int] = {}
    to_grid = Transformer.from_crs("EPSG:4326", GRID_CRS, always_xy=True)
    detections = []
    source_rows = 0
    region_rows = 0
    forest_rows = 0
    try:
        region_prepared = region
        for item in firms_files:
            path = ROOT / item["name"]
            frame = pd.read_csv(path)
            if frame.empty:
                continue
            source_rows += len(frame)
            frame = frame.drop_duplicates(subset=[col for col in
                ("latitude", "longitude", "acq_date", "acq_time", "satellite", "instrument")
                if col in frame.columns])
            for row in frame.itertuples(index=False):
                lon, lat = float(row.longitude), float(row.latitude)
                point = Point(lon, lat)
                if not region_prepared.covers(point):
                    continue
                region_rows += 1
                tile = next((entry for entry in tile_datasets if entry[2].covers(point)), None)
                if tile is None:
                    raise ValueError("firms_point_not_covered_by_worldcover_tile")
                code, dataset, _ = tile
                row_idx, col_idx = dataset.index(lon, lat)
                cache_key = (code, row_idx, col_idx)
                landcover_class = point_class_cache.get(cache_key)
                if landcover_class is None:
                    value = dataset.read(1, window=((row_idx, row_idx + 1), (col_idx, col_idx + 1)))
                    landcover_class = int(value[0, 0])
                    point_class_cache[cache_key] = landcover_class
                if landcover_class != FOREST_CLASS:
                    continue
                forest_rows += 1
                gx, gy = to_grid.transform(lon, lat)
                ix = math.floor((gx - GRID_ORIGIN_X_M) / GRID_SIZE_M)
                iy = math.floor((gy - GRID_ORIGIN_Y_M) / GRID_SIZE_M)
                grid_id = row_lookup.get((ix, iy))
                if grid_id is None:
                    continue
                raw_time = str(row.acq_time).strip().zfill(4)
                if not raw_time.isdigit() or int(raw_time[:2]) > 23 or int(raw_time[2:]) > 59:
                    raise ValueError("firms_invalid_acquisition_time")
                observed = pd.Timestamp(f"{row.acq_date} {raw_time[:2]}:{raw_time[2:]}:00", tz="UTC")
                confidence_value = getattr(row, "confidence", None)
                confidence_raw = None if confidence_value is None or pd.isna(confidence_value) else str(confidence_value).strip()
                normalized_confidence = (confidence_raw or "").strip().lower()
                confidence_class = {"l": "low", "n": "nominal", "h": "high"}.get(
                    normalized_confidence, "unknown")
                frp_value = getattr(row, "frp", None)
                try:
                    frp_mw = float(frp_value) if frp_value is not None and not pd.isna(frp_value) else np.nan
                except (TypeError, ValueError):
                    frp_mw = np.nan
                if not np.isfinite(frp_mw) or frp_mw < 0:
                    frp_mw = np.nan
                detections.append({"grid_id": grid_id, "issue_date": observed.normalize(),
                                   "observed_at_utc": observed,
                                   "latitude": lat, "longitude": lon,
                                   "projected_x_m": gx, "projected_y_m": gy,
                                   "landcover_class": landcover_class,
                                   "satellite": getattr(row, "satellite", "NOAA20"),
                                   "confidence_raw": confidence_raw,
                                   "confidence_class": confidence_class,
                                   "frp_mw": frp_mw,
                                   "quality_policy": "standard_product_all_confidence_classes_retained"})
    finally:
        for _, dataset, _ in tile_datasets:
            dataset.close()
    detected = pd.DataFrame(detections)
    if detected.empty:
        detected = pd.DataFrame(columns=["grid_id", "issue_date", "observed_at_utc", "latitude", "longitude",
                                         "projected_x_m", "projected_y_m", "confidence_raw",
                                         "confidence_class", "frp_mw"])
        counts = pd.DataFrame(columns=["grid_id", "issue_date", "n_forest_detections", "max_frp_mw"])
    else:
        counts = (detected.groupby(["grid_id", "issue_date"], as_index=False)
                  .agg(n_forest_detections=("grid_id", "size"), max_frp_mw=("frp_mw", "max")))
    stats = {"source_rows_in_downloads": source_rows,
             "detections_inside_region": region_rows,
             "detections_on_worldcover_tree_cover": forest_rows,
             "forest_grid_day_positives": len(counts),
             "confidence_class_counts": detected.confidence_class.value_counts(dropna=False).to_dict(),
             "detections_with_valid_frp": int(detected.frp_mw.notna().sum()),
             "frp_detection_coverage_fraction": float(detected.frp_mw.notna().mean()) if len(detected) else 0.0,
             "confidence_policy": "retain every NOAA-20 standard-product confidence class; preserve raw class; no universal numeric cutoff",
             "point_class_cache_entries": len(point_class_cache)}
    detected.to_parquet(run_dir / "silver" / "firms_treecover_detections.parquet", index=False)
    return counts, stats, detected


def match_weather_grid(grid_rows: list[dict], weather: pd.DataFrame) -> pd.DataFrame:
    transformer = Transformer.from_crs("EPSG:4326", GRID_CRS, always_xy=True)
    weather_locations = weather[["weather_grid_id", "source_grid_lat", "source_grid_lon"]].drop_duplicates()
    weather_xy = np.array([transformer.transform(float(lon), float(lat))
                           for lat, lon in zip(weather_locations.source_grid_lat,
                                               weather_locations.source_grid_lon)])
    rows = []
    for cell in grid_rows:
        x = GRID_ORIGIN_X_M + cell["ix"] * GRID_SIZE_M + GRID_SIZE_M / 2
        y = GRID_ORIGIN_Y_M + cell["iy"] * GRID_SIZE_M + GRID_SIZE_M / 2
        distance2 = (weather_xy[:, 0] - x) ** 2 + (weather_xy[:, 1] - y) ** 2
        nearest = int(distance2.argmin())
        rows.append({"grid_id": cell["grid_id"],
                     "weather_grid_id": weather_locations.iloc[nearest].weather_grid_id,
                     "weather_distance_km": float(math.sqrt(distance2[nearest]) / 1_000)})
    return pd.DataFrame(rows)


def fire_history_for_year(labels: pd.DataFrame, detections: pd.DataFrame, eligible_ids: list[str],
                          eligible_centers_xy: np.ndarray, year_dates: pd.DatetimeIndex,
                          coverage_dates: set[pd.Timestamp]) -> pd.DataFrame:
    fire_dates = pd.date_range(FIRE_FETCH_START_DAY, END_DAY, freq="D", tz="UTC")
    if labels.empty:
        counts = pd.DataFrame(0.0, index=fire_dates, columns=eligible_ids)
        frp = pd.DataFrame(np.nan, index=fire_dates, columns=eligible_ids)
    else:
        counts = labels.pivot_table(index="issue_date", columns="grid_id",
                                    values="n_forest_detections", aggfunc="sum")
        counts = counts.reindex(index=fire_dates, columns=eligible_ids).fillna(0.0)
        frp = labels.pivot_table(index="issue_date", columns="grid_id",
                                 values="max_frp_mw", aggfunc="max")
        frp = frp.reindex(index=fire_dates, columns=eligible_ids)
    incomplete_dates = [day for day in fire_dates if day not in coverage_dates]
    if incomplete_dates:
        counts.loc[incomplete_dates, :] = np.nan
        frp.loc[incomplete_dates, :] = np.nan
    prior_24h = counts.shift(1).reindex(year_dates)
    rolling = counts.rolling(7, min_periods=7)
    prior_7d = rolling.sum().shift(1).reindex(year_dates)
    max_frp_7d = frp.rolling(7, min_periods=1).max().shift(1).reindex(year_dates)
    active_matrix = counts.gt(0).astype(float).where(counts.notna())
    active_7d = active_matrix.rolling(7, min_periods=7).sum().shift(1).reindex(year_dates)
    history_coverage = [all(day - pd.Timedelta(offset, unit="D") in coverage_dates for offset in range(1, 8))
                        for day in year_dates]
    event_points: dict[pd.Timestamp, np.ndarray] = {}
    if not detections.empty:
        for day, group in detections.groupby("issue_date", sort=False):
            event_points[pd.Timestamp(day)] = group[["projected_x_m", "projected_y_m"]].to_numpy(dtype=float)
    neighbor_values = np.zeros((len(year_dates), len(eligible_ids)), dtype=float)
    for day_index, day in enumerate(year_dates):
        prior_days = [day - pd.Timedelta(offset, unit="D") for offset in range(1, 8)]
        if not all(item in coverage_dates for item in prior_days):
            neighbor_values[day_index, :] = np.nan
            continue
        point_groups = [event_points[item] for item in prior_days if item in event_points and len(event_points[item])]
        if point_groups:
            points = np.concatenate(point_groups, axis=0)
            tree = KDTree(points, leaf_size=40, metric="euclidean")
            neighbor_values[day_index, :] = tree.query_radius(
                eligible_centers_xy, r=NEIGHBOR_RADIUS_M, count_only=True
            )
    rows = pd.DataFrame({
        "grid_id": np.repeat(eligible_ids, len(year_dates)),
        "issue_time_utc": np.tile(year_dates.to_numpy(), len(eligible_ids)),
        "detection_count_1d": prior_24h.to_numpy().T.reshape(-1),
        "detection_count_7d": prior_7d.to_numpy().T.reshape(-1),
        "neighbor_detection_count_7d": neighbor_values.T.reshape(-1),
        "max_frp_7d": max_frp_7d.to_numpy().T.reshape(-1),
        "max_frp_7d_missing": pd.isna(max_frp_7d.to_numpy().T.reshape(-1)).astype("int8"),
        "fire_active_days_prev_7d": active_7d.to_numpy().T.reshape(-1),
        "fire_history_coverage_complete": np.tile(history_coverage, len(eligible_ids)),
    })
    rows["issue_time_utc"] = pd.to_datetime(rows.issue_time_utc, utc=True)
    rows["fire_history_mode"] = "retrospective_assumed"
    rows["fire_history_source"] = FIRMS_PRODUCT
    rows["fire_history_operational_usable"] = False
    rows["fire_history_data_status"] = np.where(rows.fire_history_coverage_complete,
                                                "api_complete_weak_proxy",
                                                "incomplete_source")
    return rows


def write_gold(run_dir: Path, grid: gpd.GeoDataFrame, grid_rows: list[dict], forest: pd.DataFrame,
               weather: pd.DataFrame, terrain: pd.DataFrame, labels: pd.DataFrame,
               detections: pd.DataFrame,
               coverage: list[dict], source_manifests: list[dict], region_meta: dict,
               firms_stats: dict) -> dict:
    static = grid.drop(columns=["region_geometry_m", "region_geometry_wgs84"]).merge(
        forest, on="grid_id", how="left", validate="one_to_one"
    )
    static = static.merge(terrain, on="grid_id", how="left", validate="one_to_one")
    weather_map = match_weather_grid(grid_rows, weather)
    static = static.merge(weather_map, on="grid_id", how="left", validate="one_to_one")
    eligible = static.loc[static.forest_fraction >= FOREST_THRESHOLD].copy()
    if eligible.empty:
        raise ValueError("no_forest_eligible_grid_cells")
    features = weather_features(weather)
    dates = pd.date_range(START_DAY, END_DAY, freq="D", tz="UTC")
    coverage_dates = {pd.Timestamp(item["date"], tz="UTC") for item in coverage
                      if item.get("status") == "api_complete"}
    target_coverage_dates = coverage_dates.intersection(set(dates))
    labels = labels.copy()
    if not labels.empty:
        labels["issue_date"] = pd.to_datetime(labels.issue_date, utc=True)
        labels_index = labels.set_index(["grid_id", "issue_date"]).n_forest_detections.to_dict()
        label_index = pd.MultiIndex.from_tuples(labels_index.keys(), names=["grid_id", "issue_time_utc"])
        label_lookup = pd.Series(list(labels_index.values()), index=label_index, dtype="int64")
    else:
        label_lookup = pd.Series(dtype="int64", index=pd.MultiIndex.from_arrays(
            [[], []], names=["grid_id", "issue_time_utc"]))
    gold_dir = run_dir / "gold"
    feature_dir = gold_dir / "grid_daily_features"
    label_dir = gold_dir / "grid_daily_labels"
    feature_dir.mkdir(parents=True, exist_ok=True)
    label_dir.mkdir(parents=True, exist_ok=True)
    static.to_parquet(gold_dir / "grid_5000m.parquet", index=False)
    features = features.set_index(["weather_grid_id", "issue_time_utc"])
    expected_rows = len(eligible) * len(dates)
    total_rows = 0
    duplicate_rows = 0
    missing_weather_rows = 0
    missing_required_fire_rows = 0
    optional_frp_null_rows = 0
    missing_core_feature_rows = 0
    unknown_label_rows = 0
    estimated_settled_label_rows = 0
    known_label_rows = 0
    weather_ready_rows = 0
    weather_coverage_24h_min = 100.0
    weather_coverage_7d_min = 100.0
    frp_event_windows = 0
    frp_available_event_windows = 0
    provenance_rows = 0
    forest_release_metadata_rows = 0
    label_status_counts: dict[str, int] = {}
    positive_rows = 0
    weak_negative_rows = 0
    positive_by_year: dict[str, int] = {}
    history_coverage_by_year: dict[str, float] = {}
    weather_numeric_features = WEATHER_FEATURES
    core_feature_columns = [*WEATHER_FEATURES, *FIRE_HISTORY_REQUIRED_FEATURES, "season_sin", "season_cos",
                            "forest_fraction", "elevation_center_m", "slope_estimate_deg"]
    schema_feature_columns = [*core_feature_columns, "max_frp_7d"]
    snapshot_id = str(uuid.uuid4())
    feature_schema_hash = hashlib.sha256(
        json.dumps(schema_feature_columns, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    static_columns = ["grid_id", "grid_version", "cell_area_km2", "region_area_km2",
                      "forest_fraction", "weather_grid_id", "weather_distance_km",
                      "elevation_center_m", "slope_estimate_deg", "terrain_source"]
    static_daily = eligible[static_columns].copy()
    eligible_ids = eligible.grid_id.tolist()
    grid_by_id = {item["grid_id"]: item for item in grid_rows}
    eligible_centers_xy = np.array([
        [GRID_ORIGIN_X_M + grid_by_id[grid_id]["ix"] * GRID_SIZE_M + GRID_SIZE_M / 2,
         GRID_ORIGIN_Y_M + grid_by_id[grid_id]["iy"] * GRID_SIZE_M + GRID_SIZE_M / 2]
        for grid_id in eligible_ids
    ], dtype=float)
    features_for_join = features.reset_index()
    feature_values = ["weather_grid_id", "issue_time_utc", *weather_numeric_features,
                      "weather_coverage_24h_pct", "weather_coverage_7d_pct",
                      "weather_coverage_pct", "weather_ready",
                      "weather_valid_end_utc", "weather_mode", "weather_source",
                      "weather_operational_usable"]
    features_for_join = features_for_join[feature_values]
    for year in range(2022, 2026):
        year_dates = dates[dates.year == year]
        frame = pd.DataFrame({
            "grid_id": np.repeat(eligible.grid_id.to_numpy(), len(year_dates)),
            "issue_time_utc": np.tile(year_dates.to_numpy(), len(eligible)),
        })
        frame["issue_time_utc"] = pd.to_datetime(frame.issue_time_utc, utc=True)
        frame["target_start_utc"] = frame.issue_time_utc
        frame["target_end_utc"] = frame.issue_time_utc + pd.Timedelta(1, unit="D")
        frame = frame.merge(static_daily, on="grid_id", how="left", validate="many_to_one")
        frame = frame.merge(features_for_join, on=["weather_grid_id", "issue_time_utc"],
                            how="left", validate="many_to_one")
        history = fire_history_for_year(labels, detections, eligible_ids, eligible_centers_xy,
                                        year_dates, coverage_dates)
        frame = frame.merge(history, on=["grid_id", "issue_time_utc"],
                            how="left", validate="one_to_one")
        keys = pd.MultiIndex.from_frame(frame[["grid_id", "issue_time_utc"]])
        matched = label_lookup.reindex(keys).to_numpy()
        matched_counts = pd.Series(matched, index=frame.index).fillna(0).astype("Int32")
        day_covered = frame.issue_time_utc.isin(target_coverage_dates)
        frame["n_forest_detections"] = matched_counts.mask(~day_covered, pd.NA)
        frame["label_detection_any"] = pd.array([
            None if not covered else int(count > 0)
            for count, covered in zip(frame.n_forest_detections, day_covered)
        ], dtype="Int8")
        frame["label_status"] = np.where(~day_covered, "unknown_source_incomplete",
                                         np.where(frame.label_detection_any.fillna(0).eq(1),
                                                  "detected_on_treecover",
                                                  "api_complete_no_detection_weak_proxy"))
        frame["target_observability_status"] = "satellite_observability_unknown_weak_proxy"
        frame["label_source"] = FIRMS_PRODUCT
        frame["label_product_quality"] = "standard_processing"
        frame["label_settlement_days_approx"] = LABEL_SETTLE_DAYS_APPROX
        frame["label_settlement_estimate_utc"] = frame.target_end_utc + pd.Timedelta(LABEL_SETTLE_DAYS_APPROX, unit="D")
        frame["label_available_at_utc"] = pd.NaT
        frame["label_availability_method"] = "standard_product_retrieved_retrospectively; exact publication time not archived"
        frame["label_settlement_status"] = np.where(~day_covered, "unknown_source",
                                                     np.where(frame.label_settlement_estimate_utc <= pd.Timestamp.now(tz="UTC"),
                                                              "estimated_settled_unverified",
                                                              "pending_or_unverified_maturity"))
        frame["target_source_api_coverage_status"] = np.where(day_covered, "api_complete", "missing_source_day")
        frame["forest_source"] = "ESA WorldCover 2021 v200 class 10 tree cover"
        frame["forest_reference_year"] = 2021
        frame["forest_mask_temporal_mode"] = "retrospective_static_2021"
        frame["forest_release_at_utc"] = pd.NaT
        frame["forest_available_from_date_utc"] = FOREST_RELEASE_DATE.date().isoformat()
        frame["forest_release_metadata_status"] = "provider_release_date_known_exact_time_unknown"
        frame["forest_operational_asof_eligible"] = frame.issue_time_utc.dt.date > FOREST_RELEASE_DATE.date()
        frame["forest_available_at_utc"] = pd.NaT
        frame["terrain_available_at_utc"] = pd.NaT
        frame["weather_vintage_id"] = None
        frame["forest_vintage_id"] = None
        frame["terrain_vintage_id"] = None
        frame["fire_history_vintage_id"] = None
        frame["label_vintage_id"] = None
        frame["source_manifest_id"] = run_dir.name
        frame["snapshot_id"] = snapshot_id
        frame["feature_version"] = FEATURE_VERSION
        frame["label_version"] = LABEL_VERSION
        frame["feature_schema_hash"] = feature_schema_hash
        frame["weather_features_end_utc"] = frame.weather_valid_end_utc
        frame["weather_available_at_utc"] = pd.NaT
        frame["max_input_available_at_utc"] = pd.Series(pd.NaT, index=frame.index, dtype="datetime64[ns, UTC]")
        frame["availability_method"] = "retrospective_assumed; source publication vintages not archived"
        frame["availability_provenance_status"] = "retrospective_only_available_at_unknown"
        frame["feature_asof_gate"] = "retrospective_only"
        frame["asof_compliant"] = False
        frame["fire_history_available_at_utc"] = pd.NaT
        frame["fire_history_available_at_method"] = "standard_product_matured_later; exact publication time not archived"
        frame["fire_history_data_status"] = np.where(frame.fire_history_coverage_complete,
                                                      "api_complete_weak_proxy", "incomplete_source")
        frame["max_frp_7d_status"] = np.select(
            [~frame.fire_history_coverage_complete,
             frame.detection_count_7d.fillna(0).eq(0),
             frame.max_frp_7d.notna()],
            ["unknown_source_coverage", "no_detections_in_window", "observed"],
            default="detection_present_frp_missing")
        day_of_year = frame.issue_time_utc.dt.dayofyear.to_numpy()
        phase = 2 * np.pi * (day_of_year - 1) / 365.2425
        frame["season_sin"] = np.sin(phase)
        frame["season_cos"] = np.cos(phase)
        frame["weather_feature_status"] = np.where(
            frame.weather_ready & frame[weather_numeric_features].notna().all(axis=1),
            "ready", "insufficient_coverage_or_missing_features")
        frame["terrain_data_status"] = np.where(frame[["elevation_center_m", "slope_estimate_deg"]].notna().all(axis=1),
                                                 "complete", "missing_terrain")
        frame["forest_data_status"] = np.where(frame.forest_fraction.notna(), "complete", "missing_forest_mask")
        missing_reason = pd.Series("", index=frame.index, dtype="object")
        for condition, reason in (
            (~day_covered, "target_source_unknown"),
            (~frame.weather_ready | frame[weather_numeric_features].isna().any(axis=1), "weather_incomplete"),
            (~frame.fire_history_coverage_complete | frame[FIRE_HISTORY_REQUIRED_FEATURES].isna().any(axis=1), "fire_history_incomplete"),
            (frame.terrain_data_status.ne("complete"), "terrain_incomplete"),
            (frame.forest_data_status.ne("complete"), "forest_mask_incomplete"),
        ):
            missing_reason += np.where(condition, reason + ";", "")
        frame["missing_reason"] = missing_reason.str.rstrip(";").replace("", pd.NA)
        frame["data_status"] = np.where(
            day_covered & frame.weather_ready & frame[weather_numeric_features].notna().all(axis=1)
            & frame[FIRE_HISTORY_REQUIRED_FEATURES].notna().all(axis=1)
            & frame[["elevation_center_m", "slope_estimate_deg", "forest_fraction"]].notna().all(axis=1),
            "complete_retrospective", "incomplete_source_or_feature")
        missing_weather_rows += int(frame[weather_numeric_features].isna().any(axis=1).sum())
        missing_required_fire_rows += int(frame[FIRE_HISTORY_REQUIRED_FEATURES].isna().any(axis=1).sum())
        optional_frp_null_rows += int(frame.max_frp_7d.isna().sum())
        missing_core_feature_rows += int(frame[core_feature_columns].isna().any(axis=1).sum())
        unknown_label_rows += int(frame.label_detection_any.isna().sum())
        estimated_settled_label_rows += int(frame.label_settlement_status.eq("estimated_settled_unverified").sum())
        known_label_rows += int(frame.label_detection_any.notna().sum())
        weather_ready_rows += int((frame.weather_ready & frame[weather_numeric_features].notna().all(axis=1)).sum())
        weather_coverage_24h_min = min(weather_coverage_24h_min,
                                       float(frame.weather_coverage_24h_pct.min()))
        weather_coverage_7d_min = min(weather_coverage_7d_min,
                                      float(frame.weather_coverage_7d_pct.min()))
        has_prior_fire = frame.detection_count_7d.gt(0)
        frp_event_windows += int(has_prior_fire.sum())
        frp_available_event_windows += int((has_prior_fire & frame.max_frp_7d.notna()).sum())
        provenance_rows += int((frame.availability_method.notna()
                                 & frame.feature_asof_gate.eq("retrospective_only")
                                 & frame.max_input_available_at_utc.isna()).sum())
        forest_release_metadata_rows += int(frame.forest_available_from_date_utc.notna().sum())
        status_counts = frame.label_status.value_counts().to_dict()
        for status, count in status_counts.items():
            label_status_counts[status] = label_status_counts.get(status, 0) + int(count)
        year_positives = int(frame.label_detection_any.fillna(0).sum())
        positive_by_year[str(year)] = year_positives
        positive_rows += year_positives
        weak_negative_rows += int(frame.label_status.eq("api_complete_no_detection_weak_proxy").sum())
        history_coverage_by_year[str(year)] = float(frame.fire_history_coverage_complete.mean())
        key_cols = ["grid_id", "issue_time_utc"]
        duplicate_rows += int(frame.duplicated(key_cols).sum())
        if frame.duplicated(key_cols).any():
            raise ValueError(f"duplicate_gold_key_in_{year}")
        total_rows += len(frame)
        label_columns = ["grid_id", "grid_version", "snapshot_id", "feature_version", "label_version",
                         "feature_schema_hash", "issue_time_utc", "target_start_utc", "target_end_utc",
                         "label_detection_any", "label_status", "target_observability_status",
                         "target_source_api_coverage_status", "n_forest_detections", "label_source",
                         "label_product_quality", "label_settlement_days_approx",
                         "label_settlement_estimate_utc", "label_available_at_utc",
                         "label_availability_method", "label_settlement_status", "label_vintage_id",
                         "source_manifest_id"]
        feature_key_columns = ["grid_id", "grid_version", "snapshot_id", "feature_version",
                               "label_version", "feature_schema_hash", "issue_time_utc"]
        feature_metadata_columns = [
            "weather_coverage_24h_pct", "weather_coverage_7d_pct", "weather_coverage_pct",
            "weather_ready", "weather_valid_end_utc", "weather_feature_status",
            "fire_history_coverage_complete", "fire_history_data_status", "max_frp_7d_status",
            "terrain_data_status", "forest_data_status", "data_status", "missing_reason",
            "max_input_available_at_utc", "availability_method", "availability_provenance_status",
            "weather_available_at_utc", "forest_available_at_utc", "terrain_available_at_utc",
            "fire_history_available_at_utc", "weather_vintage_id", "forest_vintage_id",
            "terrain_vintage_id", "fire_history_vintage_id",
            "feature_asof_gate", "asof_compliant", "source_manifest_id",
        ]
        feature_columns = [*feature_key_columns, *schema_feature_columns, *feature_metadata_columns]
        label_path = label_dir / f"issue_year={year}" / "part-0.parquet"
        feature_path = feature_dir / f"issue_year={year}" / "part-0.parquet"
        label_path.parent.mkdir(parents=True, exist_ok=True)
        feature_path.parent.mkdir(parents=True, exist_ok=True)
        frame[label_columns].to_parquet(label_path, index=False)
        frame[feature_columns].to_parquet(feature_path, index=False)
        print(f"Gold {year}: {len(frame):,} cell-days", flush=True)
    if total_rows != expected_rows:
        raise ValueError(f"gold_expected_{expected_rows}_rows_got_{total_rows}")
    required_lineage_columns = {"grid_version", "snapshot_id", "feature_version", "label_version",
                                "feature_schema_hash"}
    missing_required_feature_columns = sorted(
        (set(schema_feature_columns) | required_lineage_columns) - set(frame.columns)
    )
    lineage_consistent = (
        frame.snapshot_id.eq(snapshot_id).all()
        and frame.feature_version.eq(FEATURE_VERSION).all()
        and frame.label_version.eq(LABEL_VERSION).all()
        and frame.feature_schema_hash.eq(feature_schema_hash).all()
        and frame.grid_version.eq("tay_nguyen_5km_epsg6933_v1").all()
    )
    estimated_label_settlement_coverage = (
        estimated_settled_label_rows / known_label_rows if known_label_rows else 0.0
    )
    target_coverage_fraction = len(target_coverage_dates) / len(dates)
    history_coverage_fraction = sum(
        history_coverage_by_year[str(year)] * int((dates.year == year).sum()) for year in range(2022, 2026)
    ) / len(dates)
    terrain_numeric = terrain[["elevation_center_m", "slope_estimate_deg"]].apply(
        pd.to_numeric, errors="coerce"
    )
    terrain_values_valid = (
        np.isfinite(terrain_numeric).all(axis=1)
        & terrain_numeric.elevation_center_m.between(-500, 9_000)
        & terrain_numeric.slope_estimate_deg.between(0, 90)
    )
    manifest = {
        "run_id": run_dir.name,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "status": "complete",
        "study_region": "Tay Nguyen, Vietnam; 5 ADM1 polygons from GADM 4.1",
        "region_source": region_meta,
        "period": {"issue_start_utc": START_DAY.isoformat(),
                   "issue_end_utc_inclusive": END_DAY.isoformat(),
                   "target_horizon_hours": 24,
                   "target_observation_end_utc_exclusive": (TARGET_DATA_END_DAY + pd.Timedelta(1, unit="D")).isoformat()},
        "grid": {"size_m": GRID_SIZE_M, "crs": GRID_CRS,
                 "grid_version": "tay_nguyen_5km_epsg6933_v1",
                 "origin_x_m": GRID_ORIGIN_X_M, "origin_y_m": GRID_ORIGIN_Y_M,
                 "candidate_cells": len(grid), "forest_eligible_cells": len(eligible),
                 "forest_threshold": FOREST_THRESHOLD},
        "snapshot_id": snapshot_id,
        "feature_version": FEATURE_VERSION,
        "label_version": LABEL_VERSION,
        "forest_source": {"name": "ESA WorldCover 2021 v200", "url": WORLDCOVER_ROOT,
                          "license": "CC BY 4.0", "class_code": FOREST_CLASS,
                          "class_definition": "Tree cover only; not a legal forest inventory",
                          "reference_year": 2021,
                          "release_date_utc": FOREST_RELEASE_DATE.date().isoformat(),
                          "release_date_source_url": FOREST_RELEASE_URL,
                          "release_timestamp_precision": "date only; exact UTC time unknown",
                          "temporal_mode": "retrospective_static_2021"},
        "label_source": {"name": "NASA FIRMS", "product": FIRMS_PRODUCT,
                         "quality": "standard_processing", "api_coverage_days": len(target_coverage_dates),
                         "history_only_days": sum(1 for item in coverage
                                                   if item.get("status") == "api_complete"
                                                   and item.get("role") == "history_only"),
                         "observation_coverage": "unknown; no cloud-free observability denominator",
                         "negative_semantics": "API-complete no detection is a weak proxy, not confirmed absence of fire",
                         "label_settle_delay_days_approx": LABEL_SETTLE_DAYS_APPROX,
                         "settlement_method": "estimated from valid_end; exact source finalization time not archived",
                         "vintage_id": None,
                         "exact_available_at": "not archived; label rows retain null timestamp and estimated maturity status"},
        "weather_source": {"name": "Open-Meteo Historical Weather API", "model": WEATHER_MODEL,
                           "dataset": "ERA5 reanalysis", "spatial_resolution_degrees": 0.25,
                           "mode": "retrospective_assumed", "operational_usable": False,
                           "asof_compliant": False, "vintage_id": None,
                           "features_end_at": "issue_time_utc - 1 day; no target-day actual weather"},
        "terrain_source": next((item.get("source") for item in source_manifests
                                if "GLO-90" in item.get("source", "")), "unknown"),
        "feature_policy": "retrospective-only; no operational as-of claim because ERA5/WorldCover vintages post-date some issue times",
        "source_manifests": source_manifests,
        "operational_source_vintages": None,
        "firms_counts": firms_stats,
        "feature_schema": {"required_core_features": core_feature_columns,
                           "predictor_columns": schema_feature_columns,
                           "non_predictor_metadata_columns": [
                               "weather_coverage_24h_pct", "weather_coverage_7d_pct", "weather_coverage_pct",
                               "weather_ready", "weather_valid_end_utc", "weather_feature_status",
                               "fire_history_coverage_complete", "fire_history_data_status", "max_frp_7d_status",
                               "terrain_data_status", "forest_data_status", "data_status", "missing_reason",
                               "max_input_available_at_utc", "availability_method",
                               "availability_provenance_status", "weather_available_at_utc",
                               "forest_available_at_utc", "terrain_available_at_utc",
                               "fire_history_available_at_utc", "weather_vintage_id", "forest_vintage_id",
                               "terrain_vintage_id", "fire_history_vintage_id", "label_vintage_id",
                               "feature_asof_gate", "asof_compliant",
                               "source_manifest_id"],
                           "optional_features": ["max_frp_7d"],
                           "feature_version": FEATURE_VERSION,
                           "label_version": LABEL_VERSION,
                           "snapshot_id": snapshot_id,
                           "feature_schema_hash": feature_schema_hash,
                           "missing_required_columns": missing_required_feature_columns,
                           "lineage_consistent": bool(lineage_consistent)},
        "quality": {"expected_grid_day_rows": expected_rows,
                    "actual_grid_day_rows": total_rows,
                    "duplicate_grid_day_keys": duplicate_rows,
                    "positive_rows": positive_rows,
                    "positive_rows_by_year": positive_by_year,
                    "weak_negative_rows": weak_negative_rows,
                    "unknown_label_rows": unknown_label_rows,
                    "rows_missing_any_weather_feature": missing_weather_rows,
                    "weather_feature_completeness": 1 - missing_weather_rows / total_rows,
                    "rows_missing_any_required_fire_history_feature": missing_required_fire_rows,
                    "required_fire_history_feature_completeness": 1 - missing_required_fire_rows / total_rows,
                    "rows_with_null_optional_max_frp_7d": optional_frp_null_rows,
                    "optional_max_frp_7d_null_fraction": optional_frp_null_rows / total_rows,
                    "rows_missing_any_core_feature": missing_core_feature_rows,
                    "core_feature_completeness": 1 - missing_core_feature_rows / total_rows,
                    "label_status_counts": label_status_counts,
                    "target_source_api_coverage_fraction": target_coverage_fraction,
                    "fire_history_coverage_fraction": history_coverage_fraction,
                    "estimated_label_settlement_coverage_fraction": estimated_label_settlement_coverage,
                    "label_settlement_maturity_verified": False,
                    "weather_ready_row_fraction": weather_ready_rows / total_rows,
                    "weather_coverage_24h_min_pct": weather_coverage_24h_min,
                    "weather_coverage_7d_min_pct": weather_coverage_7d_min,
                    "max_frp_detection_window_count": frp_event_windows,
                    "max_frp_available_detection_window_count": frp_available_event_windows,
                    "max_frp_coverage_when_prior_fire_present": (frp_available_event_windows / frp_event_windows
                                                                  if frp_event_windows else 0.0),
                    "forest_raster_cell_coverage": float(forest.forest_valid_pixels.gt(0).mean()),
                    "forest_release_metadata_coverage": forest_release_metadata_rows / total_rows,
                    "forest_release_metadata_complete": forest_release_metadata_rows == total_rows,
                    "cells_without_worldcover_pixels": int(forest.forest_valid_pixels.eq(0).sum()),
                    "forest_fraction_quantiles": {str(q): float(forest.forest_fraction.quantile(q))
                                                   for q in (0, 0.25, 0.5, 0.75, 1)},
                    "weather_points": int(weather.weather_grid_id.nunique()),
                    "maximum_nearest_weather_distance_km": float(weather_map.weather_distance_km.max()),
                    "terrain_grid_coverage": float(terrain.grid_id.nunique() / len(grid)),
                    "terrain_value_valid_fraction": float(terrain_values_valid.mean()) if len(terrain_values_valid) else 0.0,
                    "terrain_elevation_min_m": (float(terrain_numeric.elevation_center_m.min())
                                                 if len(terrain_numeric) else None),
                    "terrain_elevation_max_m": (float(terrain_numeric.elevation_center_m.max())
                                                 if len(terrain_numeric) else None),
                    "terrain_slope_min_deg": (float(terrain_numeric.slope_estimate_deg.min())
                                              if len(terrain_numeric) else None),
                    "terrain_slope_max_deg": (float(terrain_numeric.slope_estimate_deg.max())
                                              if len(terrain_numeric) else None),
                    "row_availability_provenance_coverage": provenance_rows / total_rows,
                    "operational_asof_eligible_rows": 0},
        "outputs": [],
    }
    for path in sorted(path for layer in (run_dir / "silver", run_dir / "gold")
                        for path in layer.rglob("*.parquet")):
        manifest["outputs"].append({"name": str(path.relative_to(ROOT)),
                                    "sha256": sha256_file(path), "bytes": path.stat().st_size})
    manifest_path = run_dir / "manifest.json"
    save_json(manifest_path, manifest)
    quality = manifest["quality"]
    gate_reasons = []
    if duplicate_rows:
        gate_reasons.append("duplicate_grid_day_keys")
    if total_rows != expected_rows:
        gate_reasons.append("incomplete_grid_day_gold")
    if quality["target_source_api_coverage_fraction"] < 1:
        gate_reasons.append("incomplete_firms_api_coverage")
    if quality["fire_history_coverage_fraction"] < 1:
        gate_reasons.append("incomplete_fire_history_coverage")
    if quality["terrain_grid_coverage"] < 1:
        gate_reasons.append("incomplete_terrain_coverage")
    if quality["terrain_value_valid_fraction"] < 1:
        gate_reasons.append("invalid_terrain_values")
    if quality["forest_raster_cell_coverage"] < 0.99:
        gate_reasons.append("forest_raster_cell_coverage_below_99pct")
    if not quality["forest_release_metadata_complete"]:
        gate_reasons.append("forest_release_metadata_missing")
    if quality["unknown_label_rows"]:
        gate_reasons.append("unknown_target_labels_present")
    if quality["row_availability_provenance_coverage"] < 1:
        gate_reasons.append("row_availability_provenance_incomplete")
    if missing_required_feature_columns:
        gate_reasons.append("required_feature_schema_missing")
    if not lineage_consistent:
        gate_reasons.append("snapshot_or_schema_lineage_inconsistent")
    if (frp_event_windows == 0
            or quality["max_frp_coverage_when_prior_fire_present"] < 0.90):
        gate_reasons.append("max_frp_coverage_below_90pct_when_prior_fire_present")
    if (quality["weather_ready_row_fraction"] < 0.90
            or quality["weather_coverage_24h_min_pct"] < 90
            or quality["weather_coverage_7d_min_pct"] < 90):
        gate_reasons.append("weather_window_coverage_or_readiness_below_90pct")
    if quality["core_feature_completeness"] < 0.90:
        gate_reasons.append("weather_feature_completeness_below_90pct")
    if quality["estimated_label_settlement_coverage_fraction"] < 0.99:
        gate_reasons.append("estimated_label_settlement_coverage_below_99pct")
    progress = {"candidate_milestone": 70 if not gate_reasons else 62,
                "g2_data_gate": "pass" if not gate_reasons else "partial",
                "g3_gold_gate": "pass" if not gate_reasons else "partial",
                "blockers": gate_reasons,
                "operational_asof_gate": "fail_retrospective_sources",
                "note": "Retrospective-assumed G3 Gold only. Label maturity is estimated from valid_end + 150 days, not verified source finalization. Operational inference needs archived forecast vintages and source availability proof; model training/dashboard remain G4/G5."}
    manifest["progress_assessment"] = progress
    save_json(manifest_path, manifest)
    save_json(run_dir / "quality_report.json", manifest["quality"] | {"progress_assessment": progress})
    dictionary = {
        "schema_version": "wildfire-risk-grid-daily-v2",
        "grain": "one row per 5 km eligible grid cell and daily UTC issue time",
        "target": "at least one NOAA-20 VIIRS standard-product hotspot whose point falls on ESA WorldCover 2021 tree-cover class 10 in [issue_time_utc, issue_time_utc + 24h)",
        "label_detection_any": "1 for at least one detection; 0 only for a complete FIRMS API day and explicitly weak-proxy semantics; null is reserved for incomplete source coverage",
        "forest_fraction": "Share of valid WorldCover 10 m pixels in the grid-cell portion intersecting the study region that are class 10 tree cover",
        "weather_features": "ERA5 historical daily aggregates from prior completed days only; retrospective_assumed and excluded from operational inference",
        "weather_coverage_24h_pct": "Percentage of the 8 requested ERA5 daily variables present for the previous completed UTC day.",
        "weather_coverage_7d_pct": "Percentage of expected variable-day values present across the previous 7 completed UTC days.",
        "weather_coverage_pct": "Minimum of 24-hour and 7-day weather coverage percentages; weather_ready requires both windows at least 90% and derived core values present.",
        "fire_history_features": "FIRMS standard-product detections from prior 24h/7d; retrospective_assumed because exact product publication times are not archived",
        "detection_count_1d": "Deduplicated tree-cover detections assigned to this cell during the previous 24 hours; zero only with complete source coverage.",
        "detection_count_7d": "Deduplicated tree-cover detections assigned to this cell during the previous 7 days; zero only with complete source coverage.",
        "neighbor_detection_count_7d": "Deduplicated tree-cover detections within 10,000 m of the cell center during the previous 7 days; includes detections assigned to the subject cell.",
        "max_frp_7d": "Maximum same-cell FRP in MW during the previous 7 days; null when there is no qualifying FRP value, with max_frp_7d_missing and max_frp_7d_status describing the reason.",
        "confidence_policy": "Raw FIRMS confidence and normalized low/nominal/high/unknown are retained in Silver; all NOAA-20 standard-product classes are included, with no universal numeric cutoff.",
        "lineage": "Every feature and label row carries grid_version, snapshot_id, feature_version, label_version and feature_schema_hash.",
        "label_settlement_estimate_utc": "Estimated as valid_end + 150 days for standard-product backfill; not provider-confirmed finalization time.",
        "season_features": "Sine/cosine of issue-time day-of-year, available at issue time",
        "availability_fields": "per-source available_at timestamps and vintage IDs are null until an archived provider vintage is available; availability_method explains the retrospective assumption",
        "forest_release_date_utc": "ESA WorldCover 2021 v200 release date is 2022-10-28; exact intraday UTC publication time is not known",
        "slope_estimate_deg": "Central-difference terrain gradient using 4 km cardinal offsets and GLO-90 elevation samples",
        "known_limits": ["Satellite observability/cloud coverage is not available; no-hit rows are weak proxies, not confirmed non-fire.",
                         "WorldCover 2021 class 10 is a tree-cover proxy, not a current legal forest inventory.",
                         "ERA5 reanalysis is retrospective and cannot prove weather was available at each issue time.",
                         "This Gold dataset does not claim new ignition or confirmed burned area."],
    }
    save_json(gold_dir / "data_dictionary.json", dictionary)
    output_paths = sorted(path for layer in (run_dir / "silver", run_dir / "gold")
                          for path in layer.rglob("*") if path.is_file())
    output_paths.extend(path for path in (run_dir / "quality_report.json",
                                          run_dir / "source_manifest.json",
                                          run_dir / "bronze" / "firms_coverage.json") if path.exists())
    manifest["outputs"] = [{"name": str(path.relative_to(ROOT)), "sha256": sha256_file(path),
                             "bytes": path.stat().st_size} for path in output_paths]
    save_json(manifest_path, manifest)
    return manifest


def run(run_id: str | None = None, reuse_source_run_id: str | None = None) -> Path:
    run_id = run_id or f"risk_2022_2025_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    run_dir = ROOT / "data" / "wildfire_risk" / run_id
    source_dirs = []
    for source_id in safe_source_run_ids(reuse_source_run_id):
        source_dir = ROOT / "data" / "wildfire_risk" / source_id
        if not source_dir.is_dir():
            raise ValueError("reuse_source_run_not_found")
        source_dirs.append(source_dir)
    run_dir.mkdir(parents=True, exist_ok=False)
    (run_dir / "bronze").mkdir()
    (run_dir / "silver").mkdir()
    print(f"Run output: {run_dir}", flush=True)
    provinces, region, region_meta = load_region(run_dir, source_dirs)
    west, south, east, north = region.bounds
    bbox = f"{west - 0.05:.3f},{south - 0.05:.3f},{east + 0.05:.3f},{north + 0.05:.3f}"
    grid, grid_rows, _ = make_grid(region)
    grid.drop(columns=["region_geometry_m", "region_geometry_wgs84"]).to_parquet(
        run_dir / "silver" / "grid_5000m.parquet", index=False
    )
    tile_paths, forest_manifests = download_worldcover(run_dir, region, source_dirs)
    forest_params = {
        "grid_version": "tay_nguyen_5km_epsg6933_v1", "grid_size_m": GRID_SIZE_M,
        "grid_origin_x_m": GRID_ORIGIN_X_M, "grid_origin_y_m": GRID_ORIGIN_Y_M,
        "boundary_sha256": region_meta["raw_zip_sha256"],
        "forest_class": FOREST_CLASS, "forest_threshold": FOREST_THRESHOLD,
        "worldcover_tile_hashes": {code: sha256_file(path) for code, path in sorted(tile_paths.items())},
    }
    forest_fingerprint = request_fingerprint("derived:forest_fraction", forest_params)
    cached_forest = verified_silver_request_cache(source_dirs, "forest_fraction.parquet", forest_fingerprint)
    if cached_forest:
        prior_forest, _ = cached_forest
        forest = pd.read_parquet(prior_forest)
        if forest.grid_id.duplicated().any() or set(forest.grid_id) != {row["grid_id"] for row in grid_rows}:
            raise ValueError("reused_forest_fraction_grid_mismatch")
    else:
        forest_records = forest_fraction(grid_rows, tile_paths)
        forest = pd.DataFrame(forest_records)
    forest_path = run_dir / "silver" / "forest_fraction.parquet"
    forest.to_parquet(forest_path, index=False)
    save_request_cache(forest_path, forest_path.read_bytes(), "derived:forest_fraction",
                       forest_params, forest_fingerprint)
    weather_points = create_weather_points(region.bounds, region, grid_rows)
    weather, weather_manifests = collect_weather(run_dir, weather_points, source_dirs)
    weather.to_parquet(run_dir / "silver" / "era5_daily.parquet", index=False)
    terrain, terrain_manifests = collect_terrain(run_dir, grid_rows, source_dirs)
    terrain.to_parquet(run_dir / "silver" / "terrain_grid.parquet", index=False)
    map_key = firms_map_key()
    coverage, firms_manifests, availability = collect_firms(run_dir, map_key, bbox, source_dirs)
    # The key is deliberately not stored in the run manifest or printed.
    save_json(run_dir / "bronze" / "firms_coverage.json", {
        "product": FIRMS_PRODUCT,
        "min_date": availability["product"]["min_date"],
        "max_date": availability["product"]["max_date"],
        "availability_response_sha256": availability["response_sha256"],
        "retrieved_at_utc": availability["retrieved_at_utc"],
        "status": "complete" if all(item.get("status") == "api_complete" for item in coverage) else "partial",
        "days": coverage,
        "files": firms_manifests,
    })
    detection_counts, firms_stats, detections = parse_forest_detections(
        run_dir, region, grid_rows, tile_paths, firms_manifests
    )
    labels = detection_counts.copy()
    if not labels.empty:
        labels["issue_date"] = pd.to_datetime(labels.issue_date, utc=True)
    terrain_source = ("Copernicus DEM GLO-90 public AWS tiles"
                      if terrain_manifests and all(item.get("provider") == "copernicus_dem_glo90_aws"
                                                   for item in terrain_manifests)
                      else "Open-Meteo Elevation API / Copernicus GLO-90")
    manifests = [
        {"source": "GADM 4.1", "files": [{"name": region_meta["raw_zip"], "sha256": region_meta["raw_zip_sha256"]}],
         "license": region_meta["license"]},
        {"source": "ESA WorldCover 2021 v200", "license": "CC BY 4.0",
         "release_date_utc": FOREST_RELEASE_DATE.date().isoformat(),
         "release_date_source_url": FOREST_RELEASE_URL, "files": forest_manifests},
        {"source": "Open-Meteo ERA5", "license": "Open-Meteo API / Copernicus attribution", "files": weather_manifests},
        {"source": terrain_source, "files": terrain_manifests},
        {"source": "NASA FIRMS VIIRS NOAA-20 SP", "availability": availability, "files": firms_manifests},
    ]
    save_json(run_dir / "source_manifest.json", {
        "run_id": run_id, "retrieved_at_utc": datetime.now(UTC).isoformat(),
        "reused_source_run_ids": [folder.name for folder in source_dirs],
        "study_region": region_meta, "firms_bbox": bbox, "sources": manifests,
        "operational_source_vintages": None,
    })
    result = write_gold(run_dir, grid, grid_rows, forest, weather, terrain, labels, detections,
                        coverage, manifests, region_meta, firms_stats)
    print(json.dumps({"run_id": run_id,
                      "gold_path": str(run_dir / "gold"),
                      "grid_cells": result["grid"]["candidate_cells"],
                      "forest_eligible_cells": result["grid"]["forest_eligible_cells"],
                      "grid_days": result["quality"]["actual_grid_day_rows"],
                      "positive_rows": result["quality"]["positive_rows"],
                      "weather_feature_completeness": result["quality"]["weather_feature_completeness"],
                      "progress_assessment": result["progress_assessment"]},
                     indent=2, ensure_ascii=False), flush=True)
    return run_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", help="Optional unique run id; output is never overwritten.")
    parser.add_argument("--reuse-source-run-id", help="Reuse files from one or more comma-separated prior run ids; creates a new output version.")
    parser.add_argument("--offline-only", action="store_true",
                        help="disable all network requests; stop if any required verified source cache is missing")
    args = parser.parse_args()
    if args.offline_only and not args.reuse_source_run_id:
        parser.error("--offline-only requires --reuse-source-run-id")
    global OFFLINE_ONLY
    OFFLINE_ONLY = args.offline_only
    try:
        run(args.run_id, args.reuse_source_run_id)
        return 0
    except Exception as error:
        print(f"FAIL wildfire-risk Gold: {type(error).__name__}: {error}", flush=True)
        return 1
    finally:
        OFFLINE_ONLY = False


if __name__ == "__main__":
    raise SystemExit(main())
