import pandas as pd
import pytest
from pyproj import Geod

from build_gold import PRODUCTS, add_pm25_history, bbox_covers_buffer, coverage_ok, required_days, spatial_features


def test_lags_do_not_bridge_missing_hours_or_read_future():
    stamps = pd.date_range('2026-09-11', periods=28, freq='h', tz='UTC')
    frame = pd.DataFrame({'sensor_id': ['s']*28, 'observed_at': stamps, 'pm25_ugm3': list(map(float, range(28)))})
    full = add_pm25_history(frame)
    assert full.iloc[23].pm25_mean_24h == pytest.approx(11.5)
    assert pd.isna(full.iloc[22].pm25_mean_24h)
    gap = add_pm25_history(frame.drop(index=24))
    row = gap.loc[gap.observed_at.eq(stamps[25])].iloc[0]
    assert pd.isna(row.pm25_lag_1h)
    assert row.pm25_lag_3h == 22
    assert pd.isna(row.pm25_mean_24h)
    changed = frame.copy()
    changed.loc[27, 'pm25_ugm3'] = 10000
    assert add_pm25_history(changed).iloc[23].pm25_mean_24h == full.iloc[23].pm25_mean_24h


def test_coverage_requires_both_products_and_handles_midnight():
    cutoff = pd.Timestamp('2026-10-09T00:00Z')
    assert required_days(cutoff) == {'2026-10-08'}
    coverage = {(p, '2026-10-08') for p in PRODUCTS}
    assert coverage_ok(cutoff, coverage)
    assert not coverage_ok(cutoff, {(PRODUCTS[0], '2026-10-08')})
    assert not coverage_ok(pd.Timestamp('2026-10-09T01:00Z'), coverage)


def test_geodesic_radii_and_time_boundaries():
    geod = Geod(ellps='WGS84')
    points = [geod.fwd(100, 15, 90, meters)[:2] for meters in (10000, 40000, 75000, 110000, 1000, 1000)]
    fire = pd.DataFrame({'longitude': [p[0] for p in points], 'latitude': [p[1] for p in points],
                         'frp': [1., 2., 3., 4., 100., 100.],
                         'observed_at': pd.to_datetime(['2026-10-07T00:00Z', '2026-10-07T12:00Z',
                                                       '2026-10-07T23:59Z', '2026-10-07T12:00Z',
                                                       '2026-10-08T00:00Z', '2026-10-06T23:59Z'])})
    result = spatial_features(fire, 15, 100, pd.Timestamp('2026-10-08T00:00Z'), True)
    assert [result[f'fire_detections_{r}km_24h'] for r in (25, 50, 100)] == [1, 2, 3]
    assert result['frp_sum_100km_24h'] == 6
    assert result['nearest_detection_km_within_100km_24h'] == pytest.approx(10)


def test_missing_source_is_not_zero_detections():
    fire = pd.DataFrame({'observed_at': pd.to_datetime([], utc=True), 'frp': []})
    cutoff = pd.Timestamp('2026-10-08T00:00Z')
    missing = spatial_features(fire, 15, 100, cutoff, False)
    empty = spatial_features(fire, 15, 100, cutoff, True)
    assert pd.isna(missing['fire_detections_25km_24h'])
    assert empty['fire_detections_25km_24h'] == 0
    assert pd.isna(empty['nearest_detection_km_within_100km_24h'])


def test_bbox_requires_station_buffer():
    assert bbox_covers_buffer(15, 100, '90,-12,142,29')
    assert not bbox_covers_buffer(15, 90.1, '90,-12,142,29')
