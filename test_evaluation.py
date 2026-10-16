import numpy as np
import pandas as pd
import pytest

from train_evaluate import FEATURES, FIRE, HISTORY, WEATHER, features, metrics, pipeline, split_time


def test_global_time_split_purges_targets_crossing_boundary_for_all_stations():
    origins = pd.date_range('2026-09-28T18:00Z', '2026-10-05T04:00Z',freq='h')
    frame = pd.DataFrame({'feature_cutoff_utc':list(origins)*2,'station_id':['a']*len(origins)+['b']*len(origins)})
    frame['target_period_end_utc'] = frame.feature_cutoff_utc.map(lambda t:pd.Timestamp(t.value+10_800_000_000_000,tz='UTC'))
    parts = split_time(frame,pd.Timestamp('2026-09-11T00:00Z'),pd.Timestamp('2026-09-29T00:00Z'),
                       pd.Timestamp('2026-10-05T00:00Z'),pd.Timestamp('2026-10-11T00:00Z'))
    for earlier,later in [('train','validation'),('validation','test'),('refit','test')]:
        assert parts[earlier].target_period_end_utc.max() < parts[later].feature_cutoff_utc.min()
    assert parts['train'].feature_cutoff_utc.max() == pd.Timestamp('2026-09-28T20:00Z')
    assert set(parts['test'].station_id)=={'a','b'}
    assert not parts['test'].index.isin(parts['refit'].index).any()


def test_macro_mae_does_not_give_more_weight_to_station_with_more_rows():
    frame = pd.DataFrame({'station_id':['a','a','a','b'],'target_pm25_3h':[10.,10.,10.,100.]})
    value = metrics(frame,np.zeros(4))
    assert value['mae']==32.5
    assert value['macro_mae']==55
    assert value['rmse']==pytest.approx(np.sqrt((300+10000)/4))


def test_feature_allowlist_excludes_future_labels_and_encodes_bounded_no_detection():
    frame = pd.DataFrame({'feature_cutoff_utc':pd.to_datetime(['2026-10-01T12:00Z']),
                          'wind_direction_deg':[90.], 'fire_detections_100km_24h':[0],
                          'nearest_detection_km_within_100km_24h':[np.nan], 'target_pm25_3h':[9999.]})
    first = features(frame)
    frame['target_pm25_3h']=-123
    second = features(frame)
    allowed = set(sum(FEATURES.values(),[]))
    assert not allowed & {'target_pm25_3h','target_period_end_utc','ingested_at','source_batch_id','observed_at'}
    assert first.nearest_detection_encoded.iloc[0]==101
    assert first.has_detection_100km.iloc[0]==0
    pd.testing.assert_frame_equal(first.drop(columns='target_pm25_3h'),second.drop(columns='target_pm25_3h'))


def test_station_encoder_is_fit_on_training_rows_only():
    train = pd.DataFrame({field:[1.,2.] for field in HISTORY+WEATHER+FIRE})
    train['station_id']='training-station'
    model = pipeline('RF','history',{'n_estimators':1,'max_depth':2,'min_samples_leaf':1})
    model.fit(train,[10.,20.])
    test = train.copy()
    test['station_id']='unseen-station'
    model.predict(test)
    categories = model.named_steps['preprocess'].named_transformers_['station'].categories_[0]
    assert list(categories)==['training-station']
