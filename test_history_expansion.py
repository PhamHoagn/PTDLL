import pandas as pd
from shapely.geometry import box

from collect_month_context import chunks
from datetime import date
from expand_history import audit_hours, choose_locations, country_matches
from prepare_month_window import align_month
from prepare_common_window import WEATHER_FIELDS


def test_station_selection_requires_whole_window_and_excludes_known_bad_sensor():
    start, end = pd.Timestamp('2026-09-11T00:00Z'), pd.Timestamp('2026-10-10T23:00Z')
    base = {'country': {'code': 'TH'}, 'datetimeFirst': {'utc': '2022-01-01T00:00Z'},
            'datetimeLast': {'utc': '2026-10-11T00:00Z'}, 'coordinates': {'latitude': 13., 'longitude': 100.},
            'sensors': [{'id': 12, 'parameter': {'id': 2}}], 'isMonitor': True}
    locations = [{**base, 'id': 135}, {**base, 'id': 2, 'isMobile': True},
                 {**base, 'id': 3, 'datetimeFirst': {'utc': '2026-10-01T00:00Z'}},
                 {**base, 'id': 4, 'sensors': [{'id': 1304255, 'parameter': {'id': 2}}]}]
    assert [loc['id'] for loc in choose_locations(locations, 'TH', start, end)] == [135]


def test_country_geometry_rejects_mislabeled_location():
    assert country_matches({'coordinates': {'latitude': -6, 'longitude': 106}}, box(95, -11, 141, 6))
    assert not country_matches({'coordinates': {'latitude': 43.6, 'longitude': 25.3}}, box(95, -11, 141, 6))


def test_fire_request_chunks_cover_each_day_once():
    result = list(chunks(date(2026, 9, 10), date(2026, 10, 10)))
    assert sum(n for _, n in result) == 31
    assert max(n for _, n in result) == 5
    assert result[-1] == (date(2026, 10, 10), 1)


def test_full_window_audit_counts_missing_edges_and_does_not_shift_targets():
    stamps = pd.to_datetime(['2026-09-11T01:00Z', '2026-09-11T04:00Z', '2026-09-11T06:00Z'])
    air = pd.DataFrame({'sensor_id': ['s']*3, 'station_id': ['a']*3, 'observed_at': stamps,
                        'pm25_ugm3': [10., 20., 30.], 'has_flags': [False]*3, 'is_synthetic': [False]*3,
                        'coverage_pct': [100.]*3, 'complete_pct': [100.]*3,
                        'expected_interval': ['01:00:00']*3, 'observed_interval': ['01:00:00']*3})
    start, end = pd.Timestamp('2026-09-11T00:00Z'), pd.Timestamp('2026-09-12T00:00Z')
    metrics = audit_hours(air, start, end)
    assert metrics['missing_hours'] == 21
    assert metrics['exact_3h_pairs'] == 1
    assert not metrics['eligible_for_expanded_pilot']
    weather = pd.DataFrame({'station_id': ['a']*3, 'observed_at': stamps,
                            'weather_kind': ['reanalysis']*3, 'weather_model': ['era5']*3,
                            'is_synthetic': [False]*3, 'source_batch_id': ['w']*3,
                            **{field: [1.]*3 for field in WEATHER_FIELDS}})
    aligned, strict = align_month(air, weather, ['s'], start, end)
    assert len(aligned) == 3
    assert strict.iloc[0].target_pm25_3h == 20
    assert strict.target_pm25_3h.isna().sum() == 2


def test_month_boundary_includes_last_hour_but_not_next_day():
    stamps = pd.to_datetime(['2026-10-10T23:00Z', '2026-10-11T00:00Z'])
    air = pd.DataFrame({'sensor_id': ['s']*2, 'station_id': ['a']*2, 'observed_at': stamps,
                        'pm25_ugm3': [10., 20.], 'has_flags': [False]*2, 'is_synthetic': [False]*2,
                        'coverage_pct': [100.]*2, 'complete_pct': [100.]*2,
                        'expected_interval': ['01:00:00']*2, 'observed_interval': ['01:00:00']*2})
    metrics = audit_hours(air, pd.Timestamp('2026-10-10T00:00Z'), pd.Timestamp('2026-10-11T00:00Z'))
    assert metrics['strict_hours'] == 1
    assert metrics['missing_hours'] == 23
