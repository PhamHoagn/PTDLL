import pandas as pd

from prepare_common_window import exact_target, quality_mask


def test_target_does_not_cross_gaps_or_sensors():
    frame = pd.DataFrame({'sensor_id': ['a', 'a', 'a', 'a', 'b'],
                          'observed_at': pd.to_datetime(['2026-10-07T00:00Z', '2026-10-07T01:00Z',
                                                       '2026-10-07T03:00Z', '2026-10-07T07:00Z', '2026-10-07T03:00Z']),
                          'pm25_ugm3': [10., 20., 30., 40., 99.]})
    result = exact_target(frame)
    assert result.iloc[0].target_pm25_3h == 30
    assert pd.isna(result.iloc[1].target_pm25_3h)


def test_quality_gate_excludes_inconsistent_metadata():
    frame = pd.DataFrame({'has_flags': [False, False, False], 'is_synthetic': [False, False, True],
                          'coverage_pct': [100., 2400., 100.], 'complete_pct': [100., 100., 100.],
                          'expected_interval': ['01:00:00', '24:00:00', '01:00:00'],
                          'observed_interval': ['01:00:00', '24:00:00', '01:00:00']})
    assert quality_mask(frame).tolist() == [True, False, False]
