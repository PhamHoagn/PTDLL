import argparse
import json
import tempfile
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import archive_operational_vintages as archive


def _patch_collection_plan_inputs(monkeypatch, archive_root: Path) -> None:
    points = pd.DataFrame([{
        "weather_grid_id": "grid_fixture_1",
        "requested_lat": 13.0,
        "requested_lon": 107.0,
    }])
    points_path = archive_root.parent / "weather_points.parquet"
    monkeypatch.setattr(archive, "ARCHIVE_ROOT", archive_root)
    monkeypatch.setattr(archive, "CATALOG_DB_PATH", archive_root.parent / "catalog.sqlite3")
    monkeypatch.setattr(
        archive, "load_weather_points",
        lambda _gold_run_id: (points, points_path, "a" * 64),
    )
    monkeypatch.setattr(
        archive, "gold_reference_pins",
        lambda *_args: {
            "gold_manifest_sha256": "b" * 64,
            "grid_path": "data/wildfire_risk/test/gold/grid_5000m.parquet",
            "grid_sha256": "c" * 64,
        },
    )
    monkeypatch.setattr(archive, "dotenv_values", lambda _path: {})


def _collection_plan_args() -> argparse.Namespace:
    return argparse.Namespace(
        gold_run_id="risk_2022_2025_20261030T183240Z_762904c1",
        issue_time_utc="2026-11-01T00:00:00Z",
        run_time_utc="2026-10-31T00:00:00Z",
        forecast_hours=72,
    )


def _register_capture_fixture(
    archive_root: Path, catalog_path: Path, archive_id: str,
    identity: dict, *, include_key: bool = True, complete_legacy: bool = True,
) -> None:
    manifest = {
        "schema_version": 2,
        "archive_id": archive_id,
        "status": "complete",
        "created_at_utc": "2026-11-01T01:00:00Z",
        "target_end_exclusive_utc": "2026-11-02T00:00:00Z",
        "issue_time_utc": identity["issue_time_utc"],
        "gold_reference": {
            "gold_run_id": identity["gold_run_id"],
            "weather_points_sha256": identity["weather_reference_sha256"],
            "gold_manifest_sha256": identity["gold_manifest_sha256"],
            "grid_path": identity["grid_path"],
            "grid_sha256": identity["grid_sha256"],
        },
        "weather": {
            "run_initialization_time_utc": identity["run_time_utc"],
            "forecast_hours_requested": identity["forecast_hours_requested"],
            "model": identity["weather_model"],
        },
        "firms_availability": {},
    }
    if complete_legacy:
        manifest["weather"]["parameter_fingerprint"] = identity[
            "weather_parameter_fingerprint"
        ]
        manifest["firms_availability"]["endpoint_template"] = identity[
            "firms_availability_endpoint_template"
        ]
    if include_key:
        manifest["capture_key_sha256"] = archive.operational_catalog.source_capture_identity_sha256(
            identity
        )
        manifest["weather"]["parameter_fingerprint"] = identity[
            "weather_parameter_fingerprint"
        ]
        manifest["firms_availability"]["endpoint_template"] = identity[
            "firms_availability_endpoint_template"
        ]
    directory = archive_root / archive_id
    directory.mkdir(parents=True)
    (directory / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True), encoding="utf-8",
    )
    archive.operational_catalog.register_source_archive(
        archive_id, root=archive.ROOT, db_path=catalog_path, source_root=archive_root,
    )


def test_parse_utc_requires_explicit_utc_offset():
    assert archive.parse_utc("2026-11-01T00:00:00Z", "issue").isoformat() == "2026-11-01T00:00:00+00:00"
    with pytest.raises(ValueError, match="must_be_utc"):
        archive.parse_utc("2026-11-01T07:00:00+07:00", "issue")
    with pytest.raises(ValueError, match="must_be_utc"):
        archive.parse_utc("2026-11-01T00:00:00", "issue")


def test_validate_times_checks_cycle_and_target_coverage():
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    archive.validate_times(issue, run, 72)
    with pytest.raises(ValueError, match="run_hour"):
        archive.validate_times(issue, archive.parse_utc("2026-10-31T03:00:00Z", "run"), 72)
    with pytest.raises(ValueError, match="does_not_cover"):
        archive.validate_times(issue, run, 36)


def test_parse_availability_keeps_range_without_claiming_settlement():
    rows = archive.parse_availability(
        b"data_id,min_date,max_date\r\nVIIRS_NOAA20_SP,2018-04-01,2026-10-20\r\n"
    )
    assert rows == [{"data_id": "VIIRS_NOAA20_SP", "min_date": "2018-04-01", "max_date": "2026-10-20"}]
    with pytest.raises(ValueError, match="schema_missing"):
        archive.parse_availability(b"sensor,start,end\r\n")


def test_parse_availability_rejects_reversed_or_duplicate_ranges():
    with pytest.raises(ValueError, match="reversed_date_range"):
        archive.parse_availability(
            b"data_id,min_date,max_date\r\nVIIRS_NOAA20_SP,2026-10-20,2026-10-01\r\n"
        )


def test_fetch_weather_retries_transient_connection_and_timeout(monkeypatch):
    errors = iter((
        archive.requests.ConnectionError("mock connection failure"),
        archive.requests.Timeout("mock read timeout"),
    ))
    calls = []
    pauses = []

    def fake_get(*_args, **_kwargs):
        calls.append(True)
        try:
            raise next(errors)
        except StopIteration:
            return SimpleNamespace(
                status_code=200,
                headers={"Content-Type": "application/json"},
                content=b"{\"ok\":true}",
                raise_for_status=lambda: None,
            )

    monkeypatch.setattr(archive.requests, "get", fake_get)
    monkeypatch.setattr(archive.time, "sleep", pauses.append)

    body, headers, received_at, attempts = archive.fetch_weather({"hourly": "temperature_2m"})

    assert body == b"{\"ok\":true}"
    assert headers == {"content-type": "application/json"}
    assert received_at.utcoffset().total_seconds() == 0
    assert attempts == 3
    assert len(calls) == 3
    assert pauses == [1, 2]


def test_fetch_weather_stops_after_bounded_transient_failures(monkeypatch):
    calls = []
    pauses = []

    def fail_get(*_args, **_kwargs):
        calls.append(True)
        raise archive.requests.ConnectionError("mock connection failure")

    monkeypatch.setattr(archive.requests, "get", fail_get)
    monkeypatch.setattr(archive.time, "sleep", pauses.append)

    with pytest.raises(RuntimeError, match="open_meteo_fetch_failed_ConnectionError") as error:
        archive.fetch_weather({"hourly": "temperature_2m"})

    assert error.value.attempts == archive.WEATHER_MAX_ATTEMPTS
    assert len(calls) == archive.WEATHER_MAX_ATTEMPTS
    assert pauses == [1, 2]


def test_fetch_weather_retries_http_errors_and_parses_retry_after(monkeypatch):
    statuses = iter((503, 502, 200))
    pauses = []

    class FakeResponse:
        def __init__(self, status_code):
            self.status_code = status_code
            self.headers = {"Retry-After": "4", "Content-Type": "application/json"}
            self.content = b"{\"ok\":true}"

        def raise_for_status(self):
            if self.status_code >= 400:
                raise archive.requests.HTTPError(response=self)

    monkeypatch.setattr(
        archive.requests, "get", lambda *_args, **_kwargs: FakeResponse(next(statuses))
    )
    monkeypatch.setattr(archive.time, "sleep", pauses.append)

    body, _headers, _received_at, attempts = archive.fetch_weather({"hourly": "temperature_2m"})

    now = archive.parse_utc("2015-10-21T07:27:45Z", "retry_now")
    assert archive._retry_after_seconds("Wed, 21 Oct 2015 07:28:00 GMT", now_utc=now) == 15
    assert archive._retry_after_seconds("999", now_utc=now) == 30
    assert archive._retry_after_seconds("invalid", now_utc=now) == 5
    assert body == b"{\"ok\":true}"
    assert attempts == 3
    assert pauses == [4, 4]


def test_fetch_weather_does_not_retry_permanent_http_error(monkeypatch):
    calls = []
    pauses = []

    class BadRequestResponse:
        status_code = 400
        headers = {}
        content = b""

        def raise_for_status(self):
            raise archive.requests.HTTPError(response=self)

    def bad_request(*_args, **_kwargs):
        calls.append(True)
        return BadRequestResponse()

    monkeypatch.setattr(archive.requests, "get", bad_request)
    monkeypatch.setattr(archive.time, "sleep", pauses.append)

    with pytest.raises(RuntimeError, match="open_meteo_fetch_failed_http_400") as error:
        archive.fetch_weather({"hourly": "temperature_2m"})

    assert error.value.attempts == 1
    assert len(calls) == 1
    assert pauses == []
    with pytest.raises(ValueError, match="duplicate_data_id"):
        archive.parse_availability(
            b"data_id,min_date,max_date\r\nVIIRS_NOAA20_SP,2026-10-01,2026-10-20\r\n"
            b"VIIRS_NOAA20_SP,2026-10-01,2026-10-20\r\n"
        )


def test_parse_hourly_payload_builds_only_issue_window_and_marks_observed_availability():
    points = pd.DataFrame([
        {"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0},
        {"weather_grid_id": "g2", "requested_lat": 13.1, "requested_lon": 107.1},
    ])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    units = {"temperature_2m": "°C", "relative_humidity_2m": "%",
             "precipitation": "mm", "wind_speed_10m": "m/s"}
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    payload = []
    for point in points.to_dict("records"):
        payload.append({
            "latitude": point["requested_lat"], "longitude": point["requested_lon"],
            "utc_offset_seconds": 0, "hourly_units": units,
            "hourly": {
                "time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                "temperature_2m": [20.0] * len(times),
                "relative_humidity_2m": [60] * len(times),
                "precipitation": [0.0] * len(times),
                "wind_speed_10m": [3.0] * len(times),
            },
        })
    frame, summary = archive.parse_hourly_payload(payload, points, issue, run, retrieved)
    assert len(frame) == 48
    assert frame.valid_time_utc.min() == issue.isoformat()
    assert summary["weather_input_locally_complete_and_received_by_issue_time"] is True
    assert summary["model_identity_verified_by_response"] is False
    assert summary["provider_publication_time_verified"] is False
    assert set(frame.available_at_utc) == {retrieved.isoformat()}


def test_parse_hourly_payload_rejects_missing_target_hour():
    points = pd.DataFrame([{"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0}])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    times = pd.date_range(run, periods=24, freq="h", tz="UTC")
    payload = [{
        "latitude": 13.0, "longitude": 107.0, "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {"time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                   "temperature_2m": [20.0] * 24, "relative_humidity_2m": [60] * 24,
                   "precipitation": [0.0] * 24, "wind_speed_10m": [3.0] * 24},
    }]
    with pytest.raises(ValueError, match="target_window_not_24"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_parse_hourly_payload_rejects_noncontiguous_target_hours():
    points = pd.DataFrame([{"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0}])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    values = [item.strftime("%Y-%m-%dT%H:%M") for item in times]
    values[25] = "2026-11-01T01:30"
    payload = [{
        "latitude": 13.0, "longitude": 107.0, "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {"time": values, "temperature_2m": [20.0] * 72,
                   "relative_humidity_2m": [60] * 72, "precipitation": [0.0] * 72,
                   "wind_speed_10m": [3.0] * 72},
    }]
    with pytest.raises(ValueError, match="not_contiguous_hourly"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_parse_hourly_payload_rejects_response_location_order_mismatch():
    points = pd.DataFrame([
        {"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0},
        {"weather_grid_id": "g2", "requested_lat": 13.5, "requested_lon": 107.5},
    ])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    units = {"temperature_2m": "°C", "relative_humidity_2m": "%",
             "precipitation": "mm", "wind_speed_10m": "m/s"}
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    payload = []
    for point in reversed(points.to_dict("records")):
        payload.append({
            "latitude": point["requested_lat"], "longitude": point["requested_lon"],
            "utc_offset_seconds": 0, "hourly_units": units,
            "hourly": {"time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                       "temperature_2m": [20.0] * 72, "relative_humidity_2m": [60] * 72,
                       "precipitation": [0.0] * 72, "wind_speed_10m": [3.0] * 72},
        })
    with pytest.raises(ValueError, match="order_or_grid_location_mismatch"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_parse_hourly_payload_rejects_response_with_different_run_start():
    points = pd.DataFrame([{"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0}])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    times = pd.date_range(archive.parse_utc("2026-10-31T06:00:00Z", "other_run"),
                          periods=72, freq="h", tz="UTC")
    payload = [{
        "latitude": 13.0, "longitude": 107.0, "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {"time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                   "temperature_2m": [20.0] * 72, "relative_humidity_2m": [60] * 72,
                   "precipitation": [0.0] * 72, "wind_speed_10m": [3.0] * 72},
    }]
    with pytest.raises(ValueError, match="run_initialization_mismatch"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_parse_hourly_payload_rejects_different_echoed_model():
    points = pd.DataFrame([{"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0}])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    payload = [{
        "model": "gfs_seamless", "latitude": 13.0, "longitude": 107.0,
        "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {"time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                   "temperature_2m": [20.0] * 72, "relative_humidity_2m": [60] * 72,
                   "precipitation": [0.0] * 72, "wind_speed_10m": [3.0] * 72},
    }]
    with pytest.raises(ValueError, match="response_model_mismatch"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_parse_hourly_payload_rejects_nonfinite_weather_values():
    points = pd.DataFrame([{"weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0}])
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    retrieved = archive.parse_utc("2026-10-31T11:00:00Z", "retrieved")
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    payload = [{
        "latitude": 13.0, "longitude": 107.0, "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {"time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
                   "temperature_2m": [20.0] * 24 + [float("inf")] + [20.0] * 47,
                   "relative_humidity_2m": [60] * 72, "precipitation": [0.0] * 72,
                   "wind_speed_10m": [3.0] * 72},
    }]
    with pytest.raises(ValueError, match="value_not_finite"):
        archive.parse_hourly_payload(payload, points, issue, run, retrieved)


def test_plan_and_execute_block_on_orphan_running_reservation(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-running-orphan-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        candidate = archive.create_plan(_collection_plan_args())["capture_identity"]
        archive.operational_catalog.reserve_source_archive(
            "vintage_running_orphan", "2026-11-02T00:00:00Z",
            root=archive.ROOT, db_path=archive.CATALOG_DB_PATH,
            source_root=archive_root, created_at_utc="2026-11-01T00:00:00Z",
            capture_identity=candidate,
        )

        plan = archive.create_plan(_collection_plan_args())
        calls = []
        monkeypatch.setattr(archive, "fetch_weather", lambda *_args, **_kwargs: calls.append("weather"))
        monkeypatch.setattr(archive, "bounded_download", lambda *_args, **_kwargs: calls.append("firms"))
        result = archive.execute(_collection_plan_args())

        assert plan["status"] == "blocked"
        assert plan["execution_allowed"] is False
        assert plan["blockers"] == [
            "unresolved_source_archive_reservations_require_manual_review"
        ]
        assert plan["source_reservation_check"]["reservations"][0]["archive_directory_exists"] is False
        assert plan["source_reservation_check"]["reservations"][0]["manifest_status"] == (
            "archive_directory_missing"
        )
        assert result["status"] == "blocked"
        assert result["provider_requests_performed"] is False
        assert result["files_written"] is False
        assert result["writes_or_network_requests_performed"] is False
        assert calls == []
        assert list(archive_root.iterdir()) == []


def test_plan_reports_running_manifest_for_manual_reconciliation(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-running-manifest-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        archive_id = "vintage_running_manifest"
        candidate = archive.create_plan(_collection_plan_args())["capture_identity"]
        archive.operational_catalog.reserve_source_archive(
            archive_id, "2026-11-02T00:00:00Z", root=archive.ROOT,
            db_path=archive.CATALOG_DB_PATH, source_root=archive_root,
            created_at_utc="2026-11-01T00:00:00Z",
            capture_identity=candidate,
        )
        archive_dir = archive_root / archive_id
        archive_dir.mkdir()
        (archive_dir / "manifest.json").write_text(
            json.dumps({"archive_id": archive_id, "status": "running"}),
            encoding="utf-8",
        )

        plan = archive.create_plan(_collection_plan_args())
        reservation = plan["source_reservation_check"]["reservations"][0]

        assert plan["status"] == "blocked"
        assert reservation["archive_directory_exists"] is True
        assert reservation["manifest_exists"] is True
        assert reservation["manifest_status"] == "running"


def test_plan_and_execute_block_an_exact_prior_capture_before_provider_calls(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-dedupe-exact-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        clean_plan = archive.create_plan(_collection_plan_args())
        _register_capture_fixture(
            archive_root, archive.CATALOG_DB_PATH, "vintage_exact_prior",
            clean_plan["capture_identity"], include_key=True,
        )
        plan = archive.create_plan(_collection_plan_args())
        calls = []
        monkeypatch.setattr(archive, "fetch_weather", lambda *_args, **_kwargs: calls.append("weather"))
        monkeypatch.setattr(archive, "bounded_download", lambda *_args, **_kwargs: calls.append("firms"))
        result = archive.execute(_collection_plan_args())

        assert plan["status"] == "blocked"
        assert "source_archive_capture_already_exists:vintage_exact_prior" in plan["blockers"]
        assert result["status"] == "blocked"
        assert result["provider_requests_performed"] is False
        assert result["files_written"] is False
        assert result["writes_or_network_requests_performed"] is False
        assert calls == []
        assert sorted(entry.name for entry in archive_root.iterdir()) == [
            "vintage_exact_prior",
        ]


def test_plan_blocks_matching_legacy_capture_without_key(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-dedupe-legacy-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        clean_plan = archive.create_plan(_collection_plan_args())
        _register_capture_fixture(
            archive_root, archive.CATALOG_DB_PATH, "vintage_legacy_prior",
            clean_plan["capture_identity"], include_key=False, complete_legacy=False,
        )

        plan = archive.create_plan(_collection_plan_args())

        assert plan["status"] == "blocked"
        assert "source_archive_capture_requires_explicit_refresh:vintage_legacy_prior" in (
            plan["blockers"]
        )
        assert plan["capture_identity_check"]["same_core_archive_ids"] == [
            "vintage_legacy_prior",
        ]


def test_plan_blocks_incomplete_same_window_legacy_manifest(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-dedupe-ambiguous-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        archive_id = "vintage_legacy_ambiguous"
        directory = archive_root / archive_id
        directory.mkdir()
        (directory / "manifest.json").write_text(json.dumps({
            "schema_version": 2,
            "archive_id": archive_id,
            "status": "complete",
            "created_at_utc": "2026-11-01T01:00:00Z",
            "target_end_exclusive_utc": "2026-11-02T00:00:00Z",
        }), encoding="utf-8")
        archive.operational_catalog.register_source_archive(
            archive_id, root=archive.ROOT, db_path=archive.CATALOG_DB_PATH,
            source_root=archive_root,
        )

        plan = archive.create_plan(_collection_plan_args())

        assert plan["status"] == "blocked"
        assert "source_capture_identity_catalog_backfill_or_reconciliation_required" in (
            plan["blockers"]
        )


def test_plan_blocks_unindexed_legacy_source_archive(monkeypatch):
    with tempfile.TemporaryDirectory(
        prefix=".vintage-dedupe-unindexed-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir) / "sources"
        archive_root.mkdir()
        _patch_collection_plan_inputs(monkeypatch, archive_root)
        directory = archive_root / "vintage_unindexed_legacy"
        directory.mkdir()
        (directory / "manifest.json").write_text("{}", encoding="utf-8")

        plan = archive.create_plan(_collection_plan_args())

        assert plan["status"] == "blocked"
        assert plan["capture_identity_check"]["status"] == "stale"
        assert "source_capture_identity_catalog_backfill_or_reconciliation_required" in (
            plan["blockers"]
        )


def test_execute_records_failed_fetch_without_provider_artifacts(monkeypatch):
    points = pd.DataFrame([{
        "weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0,
    }])
    points_path = archive.ROOT / "data" / "test_fixture" / "era5_daily.parquet"
    with tempfile.TemporaryDirectory(
        prefix=".vintage-failure-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        temp_path = Path(temp_dir)
        monkeypatch.setattr(archive, "ARCHIVE_ROOT", temp_path)
        monkeypatch.setattr(archive, "CATALOG_DB_PATH", temp_path / "catalog.sqlite3")
        monkeypatch.setattr(
            archive, "load_weather_points",
            lambda _gold_run_id: (points, points_path, "a" * 64),
        )
        monkeypatch.setattr(
            archive, "gold_reference_pins",
            lambda *_args: {
                "gold_manifest_sha256": "b" * 64,
                "grid_path": "data/wildfire_risk/test/gold/grid_5000m.parquet",
                "grid_sha256": "c" * 64,
            },
        )

        def fail_fetch(_params):
            failure = RuntimeError("offline_test_network_disabled")
            failure.attempts = 2
            raise failure

        monkeypatch.setattr(archive, "fetch_weather", fail_fetch)
        args = argparse.Namespace(
            gold_run_id="risk_2022_2025_20261030T183240Z_762904c1",
            issue_time_utc="2026-11-01T00:00:00Z",
            run_time_utc="2026-10-31T00:00:00Z",
            forecast_hours=72,
        )

        result = archive.execute(args)
        archive_dir = temp_path / result["archive_id"]
        manifest = json.loads((archive_dir / "manifest.json").read_text(encoding="utf-8"))

        assert result["status"] == "failed"
        assert manifest["status"] == "failed"
        assert manifest["artifacts"] == []
        assert manifest["error"] == "RuntimeError:offline_test_network_disabled"
        assert manifest["weather"]["request_attempts"] == 2
        assert set(archive_dir.rglob("*")) == {archive_dir / "bronze", archive_dir / "manifest.json"}
        page = archive.operational_catalog.read_source_page(
            root=archive.ROOT, db_path=archive.CATALOG_DB_PATH,
        )
        assert page["rows"][0]["status"] == "failed"
        assert page["rows"][0]["review_state"] == "required"


def test_execute_archives_complete_mocked_forecast_and_firms_snapshot(monkeypatch):
    points = pd.DataFrame([{
        "weather_grid_id": "g1", "requested_lat": 13.0, "requested_lon": 107.0,
    }])
    points_path = archive.ROOT / "data" / "test_fixture" / "era5_daily.parquet"
    issue = archive.parse_utc("2026-11-01T00:00:00Z", "issue")
    run = archive.parse_utc("2026-10-31T00:00:00Z", "run")
    received = archive.parse_utc("2026-10-31T11:00:00Z", "received")
    times = pd.date_range(run, periods=72, freq="h", tz="UTC")
    payload = [{
        "model": archive.WEATHER_MODEL,
        "latitude": 13.0,
        "longitude": 107.0,
        "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "relative_humidity_2m": "%",
                         "precipitation": "mm", "wind_speed_10m": "m/s"},
        "hourly": {
            "time": [item.strftime("%Y-%m-%dT%H:%M") for item in times],
            "temperature_2m": [20.0] * len(times),
            "relative_humidity_2m": [60.0] * len(times),
            "precipitation": [0.0] * len(times),
            "wind_speed_10m": [3.0] * len(times),
        },
    }]
    firms_csv = (
        b"data_id,min_date,max_date\r\n"
        b"VIIRS_NOAA20_SP,2018-04-01,2026-10-31\r\n"
    )

    with tempfile.TemporaryDirectory(
        prefix=".vintage-success-test-",
        dir=archive.ROOT / "data" / "wildfire_refresh",
    ) as temp_dir:
        archive_root = Path(temp_dir)
        monkeypatch.setattr(archive, "ARCHIVE_ROOT", archive_root)
        monkeypatch.setattr(archive, "CATALOG_DB_PATH", archive_root / "catalog.sqlite3")
        monkeypatch.setattr(
            archive, "load_weather_points",
            lambda _gold_run_id: (points, points_path, "a" * 64),
        )
        monkeypatch.setattr(
            archive, "gold_reference_pins",
            lambda *_args: {
                "gold_manifest_sha256": "b" * 64,
                "grid_path": "data/wildfire_risk/test/gold/grid_5000m.parquet",
                "grid_sha256": "c" * 64,
            },
        )
        monkeypatch.setattr(
            archive, "fetch_weather",
            lambda _params: (json.dumps(payload).encode("utf-8"),
                             {"content-type": "application/json"}, received, 1),
        )
        monkeypatch.setattr(archive, "dotenv_values", lambda _path: {"FIRMS_MAP_KEY": "test-only"})

        def fake_download(_url, *, seconds, attempts):
            assert seconds == 60
            assert attempts == 2
            return firms_csv

        monkeypatch.setattr(archive, "bounded_download", fake_download)
        args = argparse.Namespace(
            gold_run_id="risk_2022_2025_20261030T183240Z_762904c1",
            issue_time_utc=issue.isoformat(),
            run_time_utc=run.isoformat(),
            forecast_hours=72,
        )

        result = archive.execute(args)
        archive_dir = Path(result["archive_path"])
        manifest_path = archive_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        weather_artifact = archive_dir / "silver" / "weather_hourly.parquet"
        weather = pd.read_parquet(weather_artifact)

        assert result["status"] == "complete"
        assert result["weather_input_locally_complete_and_received_by_issue_time"] is True
        assert result["training_ready"] is False
        assert result["weather_rows"] == archive.TARGET_HOURS
        assert result["firms_datasets"] == 1
        assert manifest["status"] == "complete"
        assert manifest["weather"]["max_request_attempts"] == archive.WEATHER_MAX_ATTEMPTS
        assert manifest["weather"]["request_attempts"] == 1
        assert manifest["gold_reference"]["gold_manifest_sha256"] == "b" * 64
        assert manifest["gold_reference"]["grid_sha256"] == "c" * 64
        assert manifest["weather"]["model_identity_verified_by_response"] is True
        assert manifest["weather"]["provider_publication_time_verified"] is False
        assert manifest["weather"]["response_sha256"] == archive.sha256_file(
            archive_dir / "bronze" / "openmeteo_single_run.json"
        )
        assert manifest["firms_availability"]["response_sha256"] == archive.sha256_file(
            archive_dir / "bronze" / "firms_data_availability.csv"
        )
        page = archive.operational_catalog.read_source_page(
            root=archive.ROOT, db_path=archive.CATALOG_DB_PATH,
        )
        assert page["rows"][0]["archive_id"] == result["archive_id"]
        assert page["rows"][0]["status"] == "complete"
        assert page["rows"][0]["manifest_sha256"] == result["manifest_sha256"]
        assert len(weather) == archive.TARGET_HOURS
        assert set(weather.valid_time_utc) == {
            (issue + timedelta(hours=hour)).isoformat() for hour in range(archive.TARGET_HOURS)
        }
        assert "test-only" not in manifest_path.read_text(encoding="utf-8")
