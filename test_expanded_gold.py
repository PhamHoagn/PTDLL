import json

import pandas as pd
import pytest

import backfill_history
from combine_history_gold import combine


def sample():
    times = pd.date_range('2026-07-31T00:00Z', periods=48, freq='h')
    return pd.DataFrame({'observed_at':times, 'sensor_id':['s']*48,
        'pm25_ugm3':list(map(float, range(48))), 'is_synthetic':[False]*48,
        'feature_row_complete':[True]*48, 'target_pm25_3h':[None]*48})


def test_target_and_rolling_history_cross_block_boundary():
    frame = sample()
    result = combine([frame.iloc[:24], frame.iloc[24:]], pd.Timestamp('2026-07-31T00:00Z'), pd.Timestamp('2026-08-02T00:00Z'))
    assert result.iloc[22].target_pm25_3h == 25.
    assert result.iloc[24].pm25_lag_1h == 23.
    assert result.iloc[24].pm25_mean_24h == 12.5
    assert result.iloc[24].complete_model_row


def test_missing_hour_is_not_interpolated_or_shifted_across():
    frame=sample().drop(index=24)
    result=combine([frame],pd.Timestamp('2026-07-31T00:00Z'),pd.Timestamp('2026-08-02T00:00Z'))
    before=result.loc[result.observed_at.eq(pd.Timestamp('2026-07-31T21:00Z'))].iloc[0]
    after=result.loc[result.observed_at.eq(pd.Timestamp('2026-08-01T01:00Z'))].iloc[0]
    assert pd.isna(before.target_pm25_3h)
    assert pd.isna(after.pm25_lag_1h) and pd.isna(after.pm25_mean_24h)


def test_overlapping_sensor_hours_rejected():
    frame=sample()
    with pytest.raises(ValueError,match='overlapping'):
        combine([frame,frame.iloc[:1]],pd.Timestamp('2026-07-31T00:00Z'),pd.Timestamp('2026-08-02T00:00Z'))


def test_openaq_cache_never_reuses_another_sensor(monkeypatch,tmp_path):
    folder=tmp_path/'data/bronze/OpenAQ/batch'
    folder.mkdir(parents=True)
    (folder/'manifest.json').write_text(json.dumps({'status':'succeeded','batch_id':'b',
        'files':[{'endpoint':'https://api.openaq.org/v3/sensors/1/hours','params':{'page':1},
                  'ingested_at':'2026-10-16','name':'hours.json','sha256':'unused'}]}))
    monkeypatch.setattr(backfill_history,'ROOT',tmp_path)
    assert backfill_history.cached('https://api.openaq.org/v3/sensors/2/hours',{'page':1}) is None
