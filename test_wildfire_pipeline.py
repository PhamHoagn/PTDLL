"""Scientific correctness gates for the hotspot pipeline, without services/network."""
import hashlib
import json

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import box

from wildfire_pipeline import (PRODUCTS, FEATURES, build_grid_days, make_grid,
                               split_days, probability_metrics, load_fire, utc_day)


def utc(day):
    return pd.Timestamp(day,tz='UTC')


def coverage(start='2026-01-01',end='2026-01-20'):
    return {(product,day) for day in pd.date_range(utc(start),utc(end),freq='D') for product in PRODUCTS}


def grid():
    return pd.DataFrame([{'cell_id':'x0000y0000','ix':0,'iy':0,'longitude':103.25,'latitude':8.25,'country_code':'VN'}])


def fire(days):
    return pd.DataFrame({'observed_at':pd.to_datetime(days,utc=True),
                         'longitude':[103.2]*len(days),'latitude':[8.2]*len(days),'frp':[10.]*len(days)})


def build(data, covered=None):
    return build_grid_days(data,coverage() if covered is None else covered,grid(),
                           '103,8,104,9',.5,utc('2026-01-09'),utc('2026-01-12'))


def test_history_ends_before_origin_and_target_is_same_day():
    f=build(fire(['2026-01-07T23:59Z','2026-01-08T12:00Z','2026-01-09T00:00Z']))
    row=f.iloc[0]
    assert row.count_previous_day==1  # Jan 7, not Jan 8 or Jan 9.
    assert row.count_7d==1
    assert row.target_detection==1
    assert row.actual_detections==1
    assert row.feature_data_end_utc==utc('2026-01-08')
    assert row.target_end_utc==utc('2026-01-10')
    assert 'target_detection' not in FEATURES
    assert 'actual_detections' not in FEATURES


def test_future_event_cannot_change_past_features():
    a=build(fire(['2026-01-03T12:00Z']))
    b=build(fire(['2026-01-03T12:00Z','2026-01-10T12:00Z']))
    pd.testing.assert_frame_equal(a.loc[a.origin_utc<utc('2026-01-11'),FEATURES],
                                  b.loc[b.origin_utc<utc('2026-01-11'),FEATURES])
    assert a.loc[a.origin_utc.eq(utc('2026-01-10')),'target_detection'].iloc[0]==0
    assert b.loc[b.origin_utc.eq(utc('2026-01-10')),'target_detection'].iloc[0]==1


def test_missing_api_is_unknown_not_zero_for_labels_and_history():
    covered=coverage()-{(PRODUCTS[0],utc('2026-01-09'))}
    result=build(fire([]),covered)
    assert pd.isna(result.iloc[0].target_detection)
    assert result.iloc[0].feature_complete
    assert not result.loc[result.origin_utc.eq(utc('2026-01-11')),'feature_complete'].iloc[0]
    assert build(fire([])).target_detection.eq(0).all()


def test_grid_fixed_by_geography_not_future_positive_locations():
    countries=gpd.GeoDataFrame({'country_code':['VN']},geometry=[box(103,8,104,9)],crs=4326)
    cells=make_grid('103,8,104,9',.5,countries)
    assert len(cells)==4
    with pytest.raises(ValueError):make_grid('103,8,104,9',.3,countries)


def test_global_daily_split_has_no_overlapping_targets_or_cells():
    dates=pd.date_range(utc('2026-01-01'),periods=20,freq='D')
    frame=pd.DataFrame({'origin_utc':dates,'target_end_utc':pd.to_datetime(dates.as_unit('ns').asi8+86_400_000_000_000,utc=True)})
    parts=split_days(frame,dates[5],dates[10],dates[15])
    assert all(len(part)==5 for part in parts.values())
    for left,right in [('train','calibration'),('calibration','validation'),('validation','test')]:
        assert parts[left].target_end_utc.max()<=parts[right].origin_utc.min()


def test_probability_metrics_range_bins_and_unbalanced_sample():
    r=probability_metrics([0,0,0,1],[0,.1,.2,1],.5)
    assert r['brier']==pytest.approx(.0125)
    assert r['precision']==r['recall']==1
    assert sum(b['rows'] for b in r['reliability_bins'])==4
    with pytest.raises(ValueError):probability_metrics([0],[1.01],.5)


def test_probability_reliability_counts_all_decimal_bin_edges():
    p=np.arange(11)/10
    r=probability_metrics([0]*10+[1],p,.5)
    assert sum(b['rows'] for b in r['reliability_bins'])==11


def test_daily_contract_rejects_non_midnight_cli_input():
    assert utc_day('2026-01-01')==utc('2026-01-01')
    with pytest.raises(ValueError):utc_day('2026-01-01T12:00:00')


def manifest(root,bbox='103,8,104,9',body=None):
    body=body or b'latitude,longitude,acq_date,acq_time,frp\n8,103,2026-01-01,1200,1\n'
    folder=root/'data/bronze/NASA_FIRMS/batch'
    folder.mkdir(parents=True)
    (folder/'fire.csv').write_bytes(body)
    data={'batch_id':'test','status':'succeeded','is_synthetic':False,'options':{'purpose':'wildfire_grid'},
          'files':[{'name':'fire.csv','sha256':hashlib.sha256(body).hexdigest(),'records':1,
                    'params':{'sensor':PRODUCTS[0],'bbox':bbox,'start_date':'2026-01-01','days':1}}]}
    (folder/'manifest.json').write_text(json.dumps(data))
    return folder


def test_checksum_corruption_stops_pipeline(tmp_path):
    folder=manifest(tmp_path)
    (folder/'fire.csv').write_bytes(b'corrupt')
    with pytest.raises(ValueError,match='checksum'):load_fire(tmp_path,'103,8,104,9',utc('2026-01-01'),utc('2026-01-02'))


def test_narrow_bbox_cannot_provide_negative_labels_for_wider_domain(tmp_path):
    manifest(tmp_path,bbox='103,8,103.5,9')
    with pytest.raises(ValueError,match='no_verified'):
        load_fire(tmp_path,'103,8,104,9',utc('2026-01-01'),utc('2026-01-02'))
