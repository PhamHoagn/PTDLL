from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd
import pytest

import inspect_operational_viirs_swaths as inspector


def _inventory_fixture():
    products = {item["short_name"]: item for item in inspector.viirs_archive.PRODUCTS}
    versions = {
        "VJ114": "002", "VJ214": None,
        "VJ103MODLL": "021", "VJ203MODLL": None,
    }
    active = {"VJ114", "VJ103MODLL"}
    queries = []
    for name, product in products.items():
        queries.append({
            "short_name": name,
            "expected_platform": product["platform"],
            "role": product["role"],
            "collection_version": versions[name],
            "returned_count": 1 if name in active else 0,
            "inventory_complete": True,
        })
    records = []
    for name in sorted(active):
        product = products[name]
        version = versions[name]
        records.append({
            "concept_id": f"concept-{name}",
            "product_short_name": name,
            "role": product["role"],
            "expected_platform": product["platform"],
            "platforms_from_cmr": ["JPSS1"],
            "collection_version": version,
            "beginning_utc": "2026-10-01T12:00:00Z",
            "ending_utc": "2026-10-01T12:06:00Z",
            "granule_ur": f"{name}.A2026274.1200.{version}.2026274121200.nc",
        })
    return queries, records


def test_pairing_matches_acquisition_platform_and_pinned_product_versions():
    queries, inventory = _inventory_fixture()
    pairs = inspector._validate_product_pairs(queries, inventory)
    assert len(pairs) == 1
    fire, geolocation = pairs[0]
    assert fire["product_short_name"] == "VJ114"
    assert geolocation["product_short_name"] == "VJ103MODLL"
    assert fire["collection_version"] == "002"
    assert geolocation["collection_version"] == "021"
    assert fire["_beginning"] == geolocation["_beginning"]
    assert fire["expected_platform"] == geolocation["expected_platform"] == "NOAA-20"


def test_pairing_rejects_mismatched_geolocation_acquisition():
    queries, inventory = _inventory_fixture()
    geo = next(item for item in inventory if item["product_short_name"] == "VJ103MODLL")
    geo["beginning_utc"] = "2026-10-01T12:06:00Z"
    geo["ending_utc"] = "2026-10-01T12:12:00Z"
    geo["granule_ur"] = "VJ103MODLL.A2026274.1206.021.2026274121800.nc"
    with pytest.raises(ValueError, match="fire_geo_acquisition_pair_missing"):
        inspector._validate_product_pairs(queries, inventory)


def test_pairing_rejects_platform_and_version_mismatches():
    queries, inventory = _inventory_fixture()
    fire = next(item for item in inventory if item["product_short_name"] == "VJ114")
    fire["platforms_from_cmr"] = ["JPSS2"]
    with pytest.raises(ValueError, match="platform_mismatch"):
        inspector._validate_product_pairs(queries, inventory)

    queries, inventory = _inventory_fixture()
    queries_by_name = {item["short_name"]: item for item in queries}
    queries_by_name["VJ114"]["collection_version"] = "003"
    with pytest.raises(ValueError, match="query_identity_mismatch"):
        inspector._validate_product_pairs(queries, inventory)


def test_pairing_rejects_granule_name_version_or_time_mismatch():
    queries, inventory = _inventory_fixture()
    fire = next(item for item in inventory if item["product_short_name"] == "VJ114")
    fire["granule_ur"] = "VJ114.A2026274.1200.003.2026274121200.nc"
    with pytest.raises(ValueError, match="version_or_time_mismatch"):
        inspector._validate_product_pairs(queries, inventory)


def test_pairing_rejects_self_consistent_but_unpinned_collection_version():
    queries, inventory = _inventory_fixture()
    query = next(item for item in queries if item["short_name"] == "VJ114")
    fire = next(item for item in inventory if item["product_short_name"] == "VJ114")
    query["collection_version"] = "003"
    fire["collection_version"] = "003"
    fire["granule_ur"] = "VJ114.A2026274.1200.003.2026274121200.nc"
    with pytest.raises(ValueError, match="query_identity_mismatch"):
        inspector._validate_product_pairs(queries, inventory)


def test_forest_eligible_grid_lookup_excludes_below_threshold_cells():
    frame = pd.DataFrame({
        "grid_id": ["eligible", "below", "at_threshold"],
        "ix": [1, 2, 3],
        "iy": [4, 5, 6],
        "forest_fraction": [0.35, 0.19, 0.20],
    })
    lookup = inspector._forest_eligible_grid_lookup(frame)
    assert lookup == {(1, 4): "eligible", (3, 6): "at_threshold"}
    assert (2, 5) not in lookup


def test_forest_eligible_grid_lookup_treats_null_fraction_as_unknown():
    frame = pd.DataFrame({
        "grid_id": ["eligible", "unknown", "below"],
        "ix": [1, 2, 3],
        "iy": [4, 5, 6],
        "forest_fraction": [0.35, np.nan, 0.19],
    })
    assert inspector._forest_eligible_grid_lookup(frame) == {(1, 4): "eligible"}


def test_forest_grid_lookup_rejects_invalid_fraction():
    frame = pd.DataFrame({
        "grid_id": ["invalid"], "ix": [0], "iy": [0],
        "forest_fraction": [1.01],
    })
    with pytest.raises(ValueError, match="forest_fraction_invalid"):
        inspector._forest_eligible_grid_lookup(frame)


def test_forest_grid_lookup_rejects_non_null_nonnumeric_fraction():
    frame = pd.DataFrame({
        "grid_id": ["invalid"], "ix": [0], "iy": [0],
        "forest_fraction": ["not-a-number"],
    })
    with pytest.raises(ValueError, match="forest_fraction_invalid"):
        inspector._forest_eligible_grid_lookup(frame)


def test_dataset_selection_requires_unique_fire_qa_and_geo_layers():
    subdatasets = [
        'HDF5:"fire.nc"://HDFEOS/GRIDS/VIIRS/Data_Fields/fire mask',
        'HDF5:"fire.nc"://HDFEOS/GRIDS/VIIRS/Data_Fields/algorithm QA',
        'NETCDF:"geo.nc":/geolocation_data/Latitude',
        'NETCDF:"geo.nc":/geolocation_data/Longitude',
    ]
    assert inspector._select_subdataset(subdatasets, "fire_mask") == subdatasets[0]
    assert inspector._select_subdataset(subdatasets, "algorithm_qa") == subdatasets[1]
    assert inspector._select_subdataset(subdatasets, "latitude") == subdatasets[2]
    assert inspector._select_subdataset(subdatasets, "longitude") == subdatasets[3]
    with pytest.raises(ValueError, match="missing_or_ambiguous:latitude"):
        inspector._select_subdataset(subdatasets + [subdatasets[2]], "latitude")


def test_artifact_hash_check_detects_mutation(tmp_path):
    artifact = tmp_path / "mock.bin"
    artifact.write_bytes(b"fixture bytes only; not satellite data")
    expected_hash = inspector._sha256_file(artifact)
    assert inspector._verify_artifact_file(artifact, artifact.stat().st_size,
                                           expected_hash) == expected_hash
    artifact.write_bytes(b"changed fixture")
    with pytest.raises(ValueError, match="artifact_hash_mismatch"):
        inspector._verify_artifact_file(artifact, artifact.stat().st_size, expected_hash)


def test_source_plan_pin_must_match_current_source():
    current = {"archive_id": "vintage_a", "source_archive_manifest_sha256": "a" * 64,
               "executable_source_archive": True, "blockers": []}
    inspector._verify_plan_pin(dict(current), current)
    changed = dict(current, source_archive_manifest_sha256="b" * 64)
    with pytest.raises(ValueError, match="source_plan_pin_mismatch"):
        inspector._verify_plan_pin(changed, current)


class _MockTransformer:
    @staticmethod
    def transform(longitude, latitude, errcheck=False):
        return np.asarray(longitude) * 5_000 + 1, np.asarray(latitude) * 5_000 + 1


def test_raw_arrays_produce_only_cell_class_and_qa_counts():
    fire_mask = np.array([[0, 7, 8], [5, 9, 4]], dtype=np.uint8)
    algorithm_qa = np.array([[0, 3, 3], [1, 2, 0]], dtype=np.uint32)
    latitude = np.array([[0.1, 0.1, 1.1], [1.1, -999.9, 1.1]], dtype=np.float32)
    longitude = np.array([[0.1, 0.2, 1.1], [1.1, 1.1, 9.1]], dtype=np.float32)
    grid = {(0, 0): "cell_00", (1, 1): "cell_11"}

    result = inspector._aggregate_arrays(
        fire_mask, algorithm_qa, latitude, longitude, grid, _MockTransformer(),
    )

    assert result["cell_00"]["fire_mask_class_counts"] == Counter({"0": 1, "7": 1})
    assert result["cell_00"]["algorithm_qa_raw_counts"] == Counter({"0": 1, "3": 1})
    assert result["cell_11"]["fire_mask_class_counts"] == Counter({"5": 1, "8": 1})
    assert result["cell_11"]["algorithm_qa_raw_counts"] == Counter({"1": 1, "3": 1})
    assert all("label" not in cell for cell in result.values())
    assert "cell_09" not in result


def test_raw_array_reader_fails_closed_on_shape_or_class_range():
    qa = np.zeros((1, 2), dtype=np.uint32)
    coordinates = np.zeros((1, 2), dtype=np.float32)
    with pytest.raises(ValueError, match="shape_mismatch"):
        inspector._aggregate_arrays(
            np.zeros((2, 2), dtype=np.uint8), qa, coordinates, coordinates,
            {(0, 0): "cell"}, _MockTransformer(),
        )
    with pytest.raises(ValueError, match="fire_mask_value_out_of_range"):
        inspector._aggregate_arrays(
            np.array([[10, 1]], dtype=np.uint8), qa, coordinates, coordinates,
            {(0, 0): "cell"}, _MockTransformer(),
        )


def test_raw_array_reader_requires_uint32_algorithm_qa():
    with pytest.raises(ValueError, match="algorithm_qa_dtype_unsupported"):
        inspector._aggregate_arrays(
            np.array([[5]], dtype=np.uint8),
            np.array([[0]], dtype=np.uint16),
            np.array([[0.1]], dtype=np.float32),
            np.array([[0.1]], dtype=np.float32),
            {(0, 0): "cell"}, _MockTransformer(),
        )


@pytest.mark.parametrize("coordinate_dtype", [np.int16, np.float64])
def test_raw_array_reader_requires_float32_geolocation(coordinate_dtype):
    with pytest.raises(ValueError, match="geolocation_dtype_unsupported"):
        inspector._aggregate_arrays(
            np.array([[5]], dtype=np.uint8),
            np.array([[0]], dtype=np.uint32),
            np.array([[0.1]], dtype=coordinate_dtype),
            np.array([[0.1]], dtype=np.float32),
            {(0, 0): "cell"}, _MockTransformer(),
        )
