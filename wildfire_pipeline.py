"""Audited FIRMS grid-day classification pilot, with chronological calibration.

python wildfire_pipeline.py run --publish
This is retrospective hotspot detection forecasting, not confirmed forest ignition.
"""
import argparse
import copy
import hashlib
import html
import io
import importlib.metadata
import json
import math
import sys
import uuid
from datetime import date, timedelta
from pathlib import Path

import geopandas as gpd
import joblib
import numpy as np
import pandas as pd
import psycopg
from dotenv import dotenv_values
from psycopg.types.json import Jsonb
from shapely.geometry import Point
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (average_precision_score, brier_score_loss,
                             confusion_matrix, log_loss, precision_recall_curve,
                             precision_score, recall_score, f1_score, roc_auc_score)

from ingest import ROOT, Batch, csv_count
from storage_admin import client as s3_client

PRODUCTS = ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT')
FEATURES = ['latitude', 'longitude', 'season_sin', 'season_cos',
            'count_previous_day', 'count_3d', 'count_7d', 'active_days_7d',
            'frp_7d', 'neighbor_count_7d']
SCHEMA_VERSION = 'hotspot-grid-day-v1'
UID = 'ptdll-wildfire-v1'
NOTICE = ('Thí điểm hồi cứu: xác suất có ít nhất một phát hiện điểm nóng FIRMS trong ô/ngày. '
          'Không phải phần trăm diện tích cháy hoặc xác suất cháy rừng đã xác nhận. '
          'Chưa có lớp phủ rừng/khí tượng theo ô; chưa kiểm chứng khả dụng nguồn tại thời điểm dự báo. '
          'Không có phát hiện không chứng minh không cháy; mây và lượt bay ảnh hưởng quan sát.')


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), encoding='utf-8')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def bbox_values(value):
    west, south, east, north = map(float, value.split(','))
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError('invalid_bbox')
    return west, south, east, north


def utc_day(value):
    """Reject hours/timezones in a daily CLI contract rather than silently shifting bins."""
    return pd.Timestamp(date.fromisoformat(value),tz='UTC')


def covers(outer, inner):
    a, b, c, d = bbox_values(outer)
    w, s, e, n = bbox_values(inner)
    return a <= w and b <= s and c >= e and d >= n


def load_fire(root, bbox, first, last):
    """Read only checksummed complete API files covering the whole fixed domain.

    API completeness is distinct from satellite observational coverage.
    Files outside the requested bbox are not used to manufacture negative labels.
    """
    frames, coverage, lineage = [], set(), []
    for path in sorted((root/'data/bronze/NASA_FIRMS').rglob('manifest.json')):
        m = json.loads(path.read_text(encoding='utf-8'))
        if (m.get('status') != 'succeeded' or m.get('is_synthetic', True)
                or m.get('options', {}).get('purpose') not in ('historical_gold', 'wildfire_grid')):
            continue
        used = []
        for item in m['files']:
            params = item.get('params', {})
            if not item['name'].endswith('.csv') or params.get('sensor') not in PRODUCTS:
                continue
            if not covers(params['bbox'], bbox):
                continue
            if Path(item['name']).name != item['name']:
                raise ValueError('invalid_source_filename')
            lo = pd.Timestamp(params['start_date'], tz='UTC')
            days = int(params['days'])
            hi = lo + pd.DateOffset(days=days)
            if hi <= first or lo > last:
                continue
            payload = (path.parent/item['name']).read_bytes()
            if hashlib.sha256(payload).hexdigest() != item['sha256']:
                raise ValueError('fire_source_checksum_mismatch')
            frame = pd.read_csv(io.BytesIO(payload), dtype={'acq_time': str})
            required = {'latitude', 'longitude', 'acq_date', 'acq_time', 'frp'}
            if not required.issubset(frame.columns) or len(frame) != item['records']:
                raise ValueError('fire_schema_or_count_mismatch')
            stamps = pd.to_datetime(frame.acq_date + 'T' + frame.acq_time.str.zfill(4).str[:2]
                                    + ':' + frame.acq_time.str.zfill(4).str[2:] + ':00Z', utc=True)
            for key in ('latitude', 'longitude', 'frp'):
                frame[key] = pd.to_numeric(frame[key], errors='raise')
            if (not np.isfinite(frame[['latitude','longitude','frp']].to_numpy()).all()
                    or (frame.frp < 0).any() or (stamps < lo).any() or (stamps >= hi).any()):
                raise ValueError('invalid_fire_values_or_dates')
            w, s, e, n = bbox_values(params['bbox'])
            if not (frame.longitude.between(w,e) & frame.latitude.between(s,n)).all():
                raise ValueError('fire_outside_source_bbox')
            # Request bounds + validated response establish API coverage, including empty responses.
            for day in pd.date_range(lo, hi-pd.DateOffset(days=1), freq='D'):
                coverage.add((params['sensor'], day))
            frame = frame.assign(observed_at=stamps, satellite=params['sensor'],
                                 instrument=frame.get('instrument', 'VIIRS'), source_batch_id=m['batch_id'])
            frames.append(frame)
            used.append({'name':item['name'], 'sha256':item['sha256']})
        if used:
            lineage.append({'batch_id':m['batch_id'], 'manifest_sha256':digest(path), 'files':used})
    if not frames:
        raise ValueError('no_verified_fire_files_for_domain')
    fire = pd.concat(frames, ignore_index=True)
    fire = fire.drop_duplicates(['satellite','instrument','latitude','longitude','observed_at'])
    w, s, e, n = bbox_values(bbox)
    fire = fire.loc[(fire.longitude >= w) & (fire.longitude < e)
                    & (fire.latitude >= s) & (fire.latitude < n)
                    & (fire.observed_at >= first) & (fire.observed_at < last+pd.DateOffset(days=1))].copy()
    return fire, coverage, lineage


def make_grid(bbox, step, countries):
    if not 0.1 <= step <= 2:
        raise ValueError('grid_step_outside_0_1_to_2_degrees')
    w, s, e, n = bbox_values(bbox)
    nx, ny = round((e-w)/step), round((n-s)/step)
    if not math.isclose(nx*step,e-w) or not math.isclose(ny*step,n-s) or nx*ny > 100000:
        raise ValueError('bbox_must_align_to_grid_or_grid_too_large')
    rows = []
    for iy in range(ny):
        for ix in range(nx):
            lon, lat = w+(ix+.5)*step, s+(iy+.5)*step
            match = countries.loc[countries.geometry.covers(Point(lon,lat))]
            if len(match) == 1:
                rows.append({'cell_id':f'x{ix:04d}y{iy:04d}', 'ix':ix, 'iy':iy,
                             'latitude':lat, 'longitude':lon, 'country_code':str(match.iloc[0].country_code)})
    if not rows:
        raise ValueError('empty_land_grid')
    return pd.DataFrame(rows)


def build_grid_days(fire, coverage, grid, bbox, step, start, end):
    """Predict [origin, origin+24h) using only [origin-8d, origin-1d).

    The one-day lag is a conservative research assumption, not proven API availability.
    Missing API days remain unknown, never negative labels or zero history.
    """
    w, s, _, _ = bbox_values(bbox)
    fire = fire.copy()
    fire['ix'] = np.floor((fire.longitude-w)/step).astype(int)
    fire['iy'] = np.floor((fire.latitude-s)/step).astype(int)
    fire['day'] = fire.observed_at.dt.floor('D')
    first = start-pd.DateOffset(days=8)
    days = pd.date_range(first,end,freq='D')
    valid = pd.Series([all((p,d) in coverage for p in PRODUCTS) for d in days],index=days)
    grouped = fire.groupby(['day','ix','iy']).agg(count=('frp','size'), frp=('frp','sum')).to_dict('index')
    rows=[]
    for cell in grid.to_dict('records'):
        counts, frps, neighbors = [], [], []
        for day in days:
            key=(day,cell['ix'],cell['iy'])
            counts.append(float(grouped.get(key,{}).get('count',0)))
            frps.append(float(grouped.get(key,{}).get('frp',0)))
            neighbor=0
            for dx in (-1,0,1):
                for dy in (-1,0,1):
                    k=(day,cell['ix']+dx,cell['iy']+dy)
                    neighbor+=int(grouped.get(k,{}).get('count',0))
            neighbors.append(neighbor)
        count=pd.Series(counts,index=days).where(valid)
        frp=pd.Series(frps,index=days).where(valid)
        neighbor=pd.Series(neighbors,index=days).where(valid)
        # For origin D, latest input day is D-2, ending at D-1 00:00 UTC.
        values=pd.DataFrame({'count_previous_day':count.shift(2),
            'count_3d':count.shift(2).rolling(3,min_periods=3).sum(),
            'count_7d':count.shift(2).rolling(7,min_periods=7).sum(),
            'active_days_7d':count.gt(0).astype(float).where(valid).shift(2).rolling(7,min_periods=7).sum(),
            'frp_7d':frp.shift(2).rolling(7,min_periods=7).sum(),
            'neighbor_count_7d':neighbor.shift(2).rolling(7,min_periods=7).sum(),
            'target_detection':count.gt(0).astype(float).where(valid),
            'actual_detections':count},index=days)
        values=values.loc[start:end].copy()
        values['origin_utc']=values.index
        index_ns=values.index.as_unit('ns').asi8
        values['feature_data_end_utc']=pd.to_datetime(index_ns-86_400_000_000_000,utc=True)
        values['target_end_utc']=pd.to_datetime(index_ns+86_400_000_000_000,utc=True)
        angle=2*np.pi*(values.index.dayofyear-1)/365.25
        values['season_sin'],values['season_cos']=np.sin(angle),np.cos(angle)
        for k,v in cell.items(): values[k]=v
        values['feature_complete']=values[FEATURES].notna().all(axis=1)
        values['api_day_complete']=valid.reindex(values.index).to_numpy()
        rows.append(values.reset_index(drop=True))
    return pd.concat(rows,ignore_index=True).sort_values(['origin_utc','cell_id']).reset_index(drop=True)


def split_days(frame, calibration_start, validation_start, test_start):
    origin,end=frame.origin_utc,frame.target_end_utc
    # A label ending at the next period boundary is complete before that period starts.
    return {'train':frame.loc[(origin<calibration_start)&(end<=calibration_start)].copy(),
            'calibration':frame.loc[(origin>=calibration_start)&(origin<validation_start)&(end<=validation_start)].copy(),
            'validation':frame.loc[(origin>=validation_start)&(origin<test_start)&(end<=test_start)].copy(),
            'test':frame.loc[origin>=test_start].copy()}


def probability_metrics(y, probability, threshold):
    y=np.asarray(y,dtype=int)
    p=np.asarray(probability,dtype=float)
    if len(y)==0 or len(y)!=len(p) or not np.isfinite(p).all() or ((p<0)|(p>1)).any():
        raise ValueError('invalid_probabilities')
    predicted=p>=threshold
    bins=[]
    bin_ids=np.minimum((p*10).astype(int),9)
    for bin_id in range(10):
        lo=bin_id/10
        mask=bin_ids==bin_id
        if mask.any(): bins.append({'lower':float(lo),'upper':float(min(1,lo+.1)),
            'rows':int(mask.sum()),'mean_probability':float(p[mask].mean()),'observed_frequency':float(y[mask].mean())})
    ece=sum(b['rows']*abs(b['mean_probability']-b['observed_frequency']) for b in bins)/len(y)
    return {'rows':len(y),'positives':int(y.sum()),'prevalence':float(y.mean()),
        'brier':float(brier_score_loss(y,p)), 'log_loss':float(log_loss(y,p,labels=[0,1])),
        'average_precision':float(average_precision_score(y,p)) if y.sum() else None,
        'roc_auc':float(roc_auc_score(y,p)) if len(set(y))==2 else None,
        'precision':float(precision_score(y,predicted,zero_division=0)),
        'recall':float(recall_score(y,predicted,zero_division=0)),
        'f1':float(f1_score(y,predicted,zero_division=0)),
        'confusion_matrix_tn_fp_fn_tp':confusion_matrix(y,predicted,labels=[0,1]).ravel().tolist(),
        'threshold':float(threshold),'ece_10_bins':float(ece),'reliability_bins':bins}


def raw_probability(model, frame):
    return model.predict_proba(frame[FEATURES])[:,1]


def calibrated_probability(bundle, frame):
    if bundle['kind']=='prior': return np.full(len(frame),bundle['prior'])
    raw=raw_probability(bundle['model'],frame)
    if bundle['kind']=='rf_raw': return raw
    score=np.log(np.clip(raw,1e-6,1-1e-6)/np.clip(1-raw,1e-6,1))
    return bundle['calibrator'].predict_proba(score.reshape(-1,1))[:,1]


def best_threshold(y,p):
    precision,recall,thresholds=precision_recall_curve(y,p)
    scores=2*precision[:-1]*recall[:-1]/np.maximum(precision[:-1]+recall[:-1],1e-15)
    return float(thresholds[int(np.argmax(scores))])


def train(frame, out, boundaries):
    usable=frame.loc[frame.feature_complete & frame.target_detection.notna()].copy()
    usable['target_detection']=usable.target_detection.astype(int)
    parts=split_days(usable,*boundaries)
    for name,part in parts.items():
        if len(part)<100 or part.origin_utc.nunique()<5 or part.target_detection.nunique()!=2 or part.target_detection.sum()<10:
            raise ValueError('insufficient_classes_days_or_rows_'+name)
    training,calibration,validation,test=(parts[k] for k in ('train','calibration','validation','test'))
    model=RandomForestClassifier(n_estimators=160,max_depth=10,min_samples_leaf=12,random_state=42,n_jobs=4)
    model.fit(training[FEATURES],training.target_detection)
    raw=raw_probability(model,calibration)
    score=np.log(np.clip(raw,1e-6,1-1e-6)/np.clip(1-raw,1e-6,1))
    calibrator=LogisticRegression(C=100,random_state=42)
    calibrator.fit(score.reshape(-1,1),calibration.target_detection)
    models={'prior':{'kind':'prior','prior':float(training.target_detection.mean())},
            'rf_raw':{'kind':'rf_raw','model':model},
            'rf_sigmoid':{'kind':'rf_sigmoid','model':model,'calibrator':calibrator}}
    validation_results={}
    thresholds={}
    for name,bundle in models.items():
        p=calibrated_probability(bundle,validation)
        thresholds[name]=best_threshold(validation.target_detection,p)
        validation_results[name]=probability_metrics(validation.target_detection,p,thresholds[name])
    selected=min(models,key=lambda name:(validation_results[name]['brier'],name))
    selection={'selected_by_validation_brier':selected,'thresholds':thresholds,'validation':validation_results,
               'test_used_for_selection':False,'features':FEATURES,
               'rf_parameters':model.get_params(),'calibrator_parameters':calibrator.get_params(),
               'boundaries_utc':[str(x) for x in boundaries],
               'protocol':'Train model on train only; sigmoid on disjoint calibration; select model/threshold on validation; test once; no refit'}
    dump(out/'selection_locked_before_test.json',selection)
    evaluated={}
    predictions=[]
    for name,bundle in models.items():
        probability=calibrated_probability(bundle,test)
        evaluated[name]=probability_metrics(test.target_detection,probability,thresholds[name])
        predicted=test[['cell_id','origin_utc','target_end_utc','latitude','longitude','country_code','target_detection','actual_detections']].copy()
        predicted['model_id']=name
        predicted['probability']=probability
        predicted['probability_pct']=100*probability
        predicted['selected']=name==selected
        predicted['threshold']=thresholds[name]
        predictions.append(predicted)
    combined=pd.concat(predictions,ignore_index=True)
    combined.to_parquet(out/'test_predictions.parquet',index=False)
    bundle={**models[selected],'features':FEATURES,'schema_version':SCHEMA_VERSION,
            'threshold':thresholds[selected],'scope':'retrospective_only'}
    joblib.dump(bundle,out/'model.joblib')
    restored=joblib.load(out/'model.joblib')
    np.testing.assert_allclose(calibrated_probability(restored,test),calibrated_probability(bundle,test),rtol=1e-12)
    summary={'selection':selection,'test':evaluated,
        'split':{k:{'rows':len(v),'days':int(v.origin_utc.nunique()),'positives':int(v.target_detection.sum()),
                    'start':str(v.origin_utc.min()),'end':str(v.target_end_utc.max())} for k,v in parts.items()},
        'deployment_ready':False,'new_ignitions_only':False,'forest_mask_available':False,
        'probability_calibrated':selected=='rf_sigmoid',
        'spatial_generalization_tested':False,'data_availability_at_origin_verified':False,
        'note':NOTICE}
    dump(out/'evaluation.json',summary)
    return summary,combined


def dashboard(run_id, first, last, step=.5, model_id='rf_raw'):
    ds={'type':'postgres','uid':'wildfire-pm25-postgres'}
    condition="run_id=(SELECT run_id FROM wildfire.run ORDER BY created_at DESC,run_id DESC LIMIT 1) AND selected AND origin_utc>=to_timestamp(${__from}/1000.0) AND origin_utc<to_timestamp(${__to}/1000.0)"
    def panel(pid,title,kind,x,y,w,h,sql=None):
        p={'id':pid,'title':title,'type':kind,'gridPos':{'x':x,'y':y,'w':w,'h':h},
           'fieldConfig':{'defaults':{},'overrides':[]},'options':{}}
        if sql: p.update(datasource=ds,targets=[{'refId':'A','datasource':ds,'rawSql':sql,'rawQuery':True,'format':'table','editorMode':'code'}])
        return p
    intro=panel(1,'Dự báo điểm nóng cháy · xác suất 24 giờ', 'text',0,0,24,5)
    intro['options']={'mode':'markdown','content':'**BẢN THÍ ĐIỂM HỒI CỨU — KHÔNG PHẢI CẢNH BÁO HIỆN TẠI.**  \n'+NOTICE+f'  \nMỗi ô {step}°, chỉ giữ ô có tâm trên đất liền. Mô hình chọn bằng validation: **{model_id}**. '+('Đã qua bước sigmoid trên tập calibration riêng. ' if model_id=='rf_sigmoid' else 'Không chọn biến thể sigmoid; phần trăm chưa được công nhận là xác suất đã hiệu chỉnh. ')+'Bản đồ hiển thị **ngày gần nhất trong khoảng chọn**, không cộng hoặc lấy cực đại xác suất qua nhiều ngày. Xem độ hiệu chỉnh và baseline trước khi sử dụng. Nhãn 1 gồm cả phát hiện mới và đang tiếp diễn.'}
    map_sql=f'''WITH filtered AS (SELECT * FROM wildfire.prediction WHERE {condition}),
        last_day AS (SELECT max(origin_utc) AS latest_origin FROM filtered)
        SELECT cell_id AS "Ô lưới",probability_pct AS "Xác suất (%)",
          country_code AS "Quốc gia",latitude,longitude,origin_utc AS "Ngày dự báo UTC",
          target_end_utc AS "Kết thúc 24h UTC",
          target_detection AS "Thực tế có phát hiện",actual_detections AS "Số phát hiện thực tế"
        FROM filtered WHERE origin_utc=(SELECT latest_origin FROM last_day) ORDER BY probability_pct DESC'''
    latest_sql='WITH latest AS ('+map_sql+') '
    stats=[]
    for pid,title,x,query,unit in [
        (6,'Bắt đầu dự báo · UTC',0,'SELECT extract(epoch FROM min("Ngày dự báo UTC"))*1000 AS "Bắt đầu" FROM latest','dateTimeAsIso'),
        (7,'Kết thúc dự báo · sau 24 giờ',6,'SELECT extract(epoch FROM max("Kết thúc 24h UTC"))*1000 AS "Kết thúc" FROM latest','dateTimeAsIso'),
        (8,'Xác suất cao nhất · ngày đang hiển thị',12,'SELECT max("Xác suất (%)") AS "Xác suất cao nhất" FROM latest','percent'),
        (9,'Số ô có dự báo · ngày đang hiển thị',18,'SELECT count(*) AS "Số ô" FROM latest','none')]:
        stat=panel(pid,title,'stat',x,5,6,4,latest_sql+query)
        stat['fieldConfig']['defaults']={'unit':unit,'decimals':2 if unit=='percent' else 0,'noValue':'Không có dữ liệu'}
        stat['options']={'reduceOptions':{'calcs':['lastNotNull'],'fields':'','values':False},
                         'textMode':'value','colorMode':'value','graphMode':'none','justifyMode':'center'}
        stats.append(stat)
    mp=panel(2,'Xác suất phát hiện điểm nóng trong 24 giờ · di chuột vào điểm để xem %', 'geomap',0,9,14,14,map_sql)
    mp['fieldConfig']['defaults']={'decimals':2,'color':{'mode':'continuous-YlRd'}}
    mp['fieldConfig']['overrides']=[{'matcher':{'id':'byName','options':'Xác suất (%)'},
        'properties':[{'id':'unit','value':'percent'},{'id':'min','value':0},{'id':'max','value':100}]}]
    mp['options']={'view':{'id':'coords','lat':16,'lon':106,'zoom':5},
        'basemap':{'type':'osm-standard','name':'OpenStreetMap','config':{}},
        'layers':[{'type':'markers','name':'Xác suất theo ô lưới · %','tooltip':True,
            'filterData':{'id':'byRefId','options':'A'},'location':{'mode':'coords','latitude':'latitude','longitude':'longitude'},
            'config':{'showLegend':True,'style':{'color':{'field':'Xác suất (%)','fixed':'red'},
            'size':{'fixed':5,'min':4,'max':14},'opacity':.85,'rotation':{'fixed':0},'textConfig':{'fontSize':12},'symbol':{'fixed':'img/icons/marker/circle.svg','mode':'fixed'}}}}],
        'controls':{'showZoom':True,'mouseWheelZoom':False,'showAttribution':True,'showScale':True},'tooltip':{'mode':'details'}}
    top=panel(3,'Top 20 ô · xác suất phát hiện trong 24 giờ (%)', 'table',14,9,10,14,
              'SELECT "Ô lưới","Xác suất (%)","Thực tế có phát hiện" FROM ('+map_sql+') ranked ORDER BY "Xác suất (%)" DESC,"Ô lưới" LIMIT 20')
    top['options']={'showHeader':True,'cellHeight':'md','sortBy':[{'displayName':'Xác suất (%)','desc':True}]}
    top['fieldConfig']['defaults']={'custom':{'width':100},'decimals':2}
    top['fieldConfig']['overrides']=[{'matcher':{'id':'byName','options':'Xác suất (%)'},
        'properties':[{'id':'unit','value':'percent'},{'id':'min','value':0},{'id':'max','value':100},
                      {'id':'color','value':{'mode':'continuous-YlRd'}},
                      {'id':'custom.cellOptions','value':{'type':'color-background','mode':'gradient'}}]},
        {'matcher':{'id':'byName','options':'Thực tế có phát hiện'},'properties':[
            {'id':'displayName','value':'Thực tế'},
            {'id':'mappings','value':[{'type':'value','options':{'0':{'text':'Không thấy'},'1':{'text':'Có'}}}]}]}]
    metrics_sql='''SELECT m.key AS "Mô hình",m.key=r.report->'evaluation'->'selection'->>'selected_by_validation_brier' AS "Được chọn",
        (m.value->>'brier')::float AS "Brier (thấp tốt)", (m.value->>'average_precision')::float AS "Average precision",
        (m.value->>'precision')::float AS "Precision",(m.value->>'recall')::float AS "Recall",
        (m.value->>'ece_10_bins')::float AS "Sai lệch hiệu chỉnh ECE",(m.value->>'rows')::int AS "Mẫu test"
        FROM wildfire.run r,jsonb_each(r.report->'evaluation'->'test') m
        WHERE r.run_id=(SELECT run_id FROM wildfire.run ORDER BY created_at DESC,run_id DESC LIMIT 1)'''
    metric=panel(4,'Đánh giá test theo thời gian · so với baseline', 'table',0,23,24,8,metrics_sql)
    metric['options']={'showHeader':True}
    trend=panel(5,'Số ô có phát hiện thực tế theo ngày trong tập test','timeseries',0,31,24,8,
        f'SELECT origin_utc AS time,sum(target_detection) AS "Ô có phát hiện" FROM wildfire.prediction WHERE {condition} GROUP BY origin_utc ORDER BY origin_utc')
    trend['targets'][0]['format']='time_series'
    return {'uid':UID,'title':'PTDLL · Dự báo điểm nóng cháy 24 giờ','tags':['ptdll-managed','wildfire','hồi cứu'],
        'schemaVersion':41,'version':0,'editable':True,'timezone':'utc','refresh':'',
        'time':{'from':first.isoformat(),'to':last.isoformat()},'panels':[intro,*stats,mp,top,metric,trend]}


def publish(out, report, predictions):
    """Verify all external writes before marking a local run published."""
    env=dotenv_values(ROOT/'.env')
    run_id=report['run_id']
    s3=s3_client()
    for name in ('grid_day.parquet','grid.parquet','model.joblib','evaluation.json','selection_locked_before_test.json','test_predictions.parquet','pipeline_source.py','report.json'):
        body=(out/name).read_bytes()
        key=f'wildfire/run_id={run_id}/{name}'
        s3.put_object(Bucket='gold',Key=key,Body=body)
        if s3.get_object(Bucket='gold',Key=key)['Body'].read()!=body: raise ValueError('wildfire_s3_roundtrip_failed')
    records=json.loads(predictions.to_json(orient='records',date_format='iso',double_precision=15))
    with psycopg.connect(host='127.0.0.1',port=env.get('POSTGRES_PORT','55432'),user=env['POSTGRES_USER'],password=env['POSTGRES_PASSWORD'],dbname=env['POSTGRES_DB'],connect_timeout=10) as conn:
        conn.execute('''CREATE SCHEMA IF NOT EXISTS wildfire;
            CREATE TABLE IF NOT EXISTS wildfire.run (run_id uuid PRIMARY KEY,created_at timestamptz NOT NULL,report jsonb NOT NULL);
            CREATE TABLE IF NOT EXISTS wildfire.prediction (
                run_id uuid NOT NULL REFERENCES wildfire.run(run_id),cell_id text NOT NULL,model_id text NOT NULL,
                origin_utc timestamptz NOT NULL,target_end_utc timestamptz NOT NULL,
                latitude double precision NOT NULL,longitude double precision NOT NULL,country_code text NOT NULL,
                probability double precision NOT NULL CHECK(probability BETWEEN 0 AND 1),
                probability_pct double precision NOT NULL CHECK(probability_pct BETWEEN 0 AND 100),
                target_detection integer NOT NULL CHECK(target_detection IN (0,1)),actual_detections integer NOT NULL,
                selected boolean NOT NULL,payload jsonb NOT NULL,PRIMARY KEY(run_id,cell_id,model_id,origin_utc));
            CREATE INDEX IF NOT EXISTS wildfire_prediction_time ON wildfire.prediction(run_id,origin_utc,selected);''')
        existing=conn.execute('SELECT report FROM wildfire.run WHERE run_id=%s',(run_id,)).fetchone()
        if existing and existing[0]!=report: raise ValueError('existing_wildfire_run_differs')
        conn.execute('INSERT INTO wildfire.run VALUES (%s,%s,%s) ON CONFLICT DO NOTHING',(run_id,report['created_at'],Jsonb(report)))
        columns=['cell_id','model_id','origin_utc','target_end_utc','latitude','longitude','country_code','probability','probability_pct','target_detection','actual_detections','selected']
        rows=[(run_id,*(r[k] for k in columns),Jsonb(r)) for r in records]
        with conn.cursor() as cursor:
            cursor.executemany('INSERT INTO wildfire.prediction (run_id,'+','.join(columns)+',payload) VALUES ('+','.join(['%s']*14)+') ON CONFLICT DO NOTHING',rows)
        restored=conn.execute('SELECT payload FROM wildfire.prediction WHERE run_id=%s ORDER BY cell_id,model_id,origin_utc',(run_id,)).fetchall()
        if [x[0] for x in restored]!=sorted(records,key=lambda r:(r['cell_id'],r['model_id'],r['origin_utc'])): raise ValueError('wildfire_sql_roundtrip_failed')
    from grafana_dashboard import session, verify
    http,base,_=session()
    http.trust_env=False
    first=predictions.origin_utc.min().to_pydatetime()
    last=predictions.target_end_utc.max().to_pydatetime()
    d=dashboard(run_id,first,last,report['step_degrees'],report['evaluation']['selection']['selected_by_validation_brier'])
    checks=verify(http,base,d,[],first,last)
    old=http.get(base+'/api/dashboards/uid/'+UID,timeout=15)
    if old.status_code==200:
        previous=old.json()
        if 'ptdll-managed' not in previous['dashboard'].get('tags',[]): raise ValueError('dashboard_not_managed')
        backup=ROOT/'backups/grafana'
        backup.mkdir(parents=True,exist_ok=True)
        dump(backup/f'{UID}-v{previous["dashboard"]["version"]}-{run_id}.json',previous)
        d.update(id=previous['dashboard']['id'],version=previous['dashboard']['version'])
    elif old.status_code!=404: old.raise_for_status()
    response=http.post(base+'/api/dashboards/db',json={'dashboard':d,'overwrite':False,'message':'Retrospective 24h FIRMS hotspot probability pilot'},timeout=20)
    response.raise_for_status()
    saved=http.get(base+'/api/dashboards/uid/'+UID,timeout=15)
    saved.raise_for_status()
    dump(ROOT/'dashboards/ptdll-wildfire.json',saved.json()['dashboard'])
    dump(out/'publication.json',{'sql_rows':len(records),'s3_verified':True,'dashboard':base+'/d/'+UID,'query_checks':checks})
    return base+'/d/'+UID


def track_mlflow(out,report):
    import mlflow
    from mlflow import MlflowClient
    env=dotenv_values(ROOT/'.env')
    uri='http://127.0.0.1:'+env.get('MLFLOW_PORT','5000')
    mlflow.set_tracking_uri(uri)
    client=MlflowClient(tracking_uri=uri)
    name='wildfire-grid-day-retrospective'
    experiment=client.get_experiment_by_name(name)
    experiment_id=experiment.experiment_id if experiment else client.create_experiment(name)
    run=client.create_run(experiment_id,tags={'mlflow.runName':report['run_id'],'purpose':'retrospective-hotspot-pilot','deployment_ready':'false'})
    try:
        for key,value in {'schema':SCHEMA_VERSION,'bbox':report['bbox'],'step_degrees':report['step_degrees'],'features':','.join(FEATURES),
                          'selected':report['evaluation']['selection']['selected_by_validation_brier']}.items(): client.log_param(run.info.run_id,key,str(value))
        for model,metrics in report['evaluation']['test'].items():
            for key in ('brier','average_precision','roc_auc','precision','recall','f1','ece_10_bins'):
                if metrics[key] is not None: client.log_metric(run.info.run_id,model+'_'+key,metrics[key])
        for name in ('report.json','evaluation.json','model.joblib','selection_locked_before_test.json','test_predictions.parquet'):
            client.log_artifact(run.info.run_id,str(out/name))
        client.log_artifact(run.info.run_id,str(out/'pipeline_source.py'),'source')
        client.set_terminated(run.info.run_id)
    except Exception:
        client.set_terminated(run.info.run_id,status='FAILED')
        raise
    dump(out/'mlflow.json',{'run_id':run.info.run_id,'experiment_id':experiment_id})


def run(args):
    start=utc_day(args.start)
    end=utc_day(args.end)
    boundaries=[utc_day(v) for v in (args.calibration_start,args.validation_start,args.test_start)]
    if not start<boundaries[0]<boundaries[1]<boundaries[2]<=end or (end-start).days>730:
        raise ValueError('invalid_chronological_protocol')
    out=ROOT/'data/wildfire'/str(uuid.uuid4())
    out.mkdir(parents=True)
    (out/'pipeline_source.py').write_bytes(Path(__file__).read_bytes())
    state={'run_id':out.name,'status':'running','stage':'inputs'}
    dump(out/'state.json',state)
    try:
        print('RUN',out.name,flush=True)
        # Boundary is pinned in the manifest; no silently selected Silver snapshot.
        boundary=(ROOT/'data/boundaries'/str(uuid.UUID(args.boundary_run))/'sea_countries.parquet')
        countries=gpd.read_parquet(boundary)
        if countries.crs is None or countries.crs.to_epsg()!=4326 or not countries.geometry.is_valid.all():
            raise ValueError('invalid_country_crs_or_geometry')
        grid=make_grid(args.bbox,args.step,countries)
        fire,coverage,lineage=load_fire(ROOT,args.bbox,start-pd.DateOffset(days=8),end)
        frame=build_grid_days(fire,coverage,grid,args.bbox,args.step,start,end)
        grid.to_parquet(out/'grid.parquet',index=False)
        frame.to_parquet(out/'grid_day.parquet',index=False)
        state['stage']='training'
        dump(out/'state.json',state)
        print('DATA',len(grid),'cells',len(frame),'grid-days',int(frame.target_detection.sum()),'positive days',flush=True)
        evaluation,predictions=train(frame,out,boundaries)
        report={'run_id':out.name,'created_at':pd.Timestamp.now(tz='UTC').isoformat(),'schema_version':SCHEMA_VERSION,
            'bbox':args.bbox,'step_degrees':args.step,'start_utc':str(start),'end_utc':str(end+pd.DateOffset(days=1)),
            'grid_cells':len(grid),'grid_days':len(frame),'valid_model_rows':int((frame.feature_complete&frame.target_detection.notna()).sum()),
            'unknown_label_rows':int(frame.target_detection.isna().sum()),'missing_history_rows':int((~frame.feature_complete).sum()),
            'source_fire_rows':len(fire),'boundary_run':args.boundary_run,'boundary_sha256':digest(boundary),
            'grid_policy':'Fixed geographic grid, land by cell center; no selection by future detections; no forest mask',
            'source_lineage':lineage,'feature_delay_days':1,'evaluation':evaluation,
            'files':{name:digest(out/name) for name in ('grid_day.parquet','grid.parquet','model.joblib','test_predictions.parquet','selection_locked_before_test.json','evaluation.json','pipeline_source.py')},
            'code_sha256':digest(Path(__file__)),'is_synthetic':False,'retrospective_only':True}
        report['versions']={name:importlib.metadata.version(name) for name in
                            ('pandas','numpy','scikit-learn','joblib','pyarrow','geopandas','shapely','mlflow-skinny')}
        dump(out/'report.json',report)
        table=pd.DataFrame([{k:v for k,v in {'model':name,**m}.items() if k not in ('reliability_bins','confusion_matrix_tn_fp_fn_tp')} for name,m in evaluation['test'].items()]).to_html(index=False)
        (out/'report.html').write_text('<!doctype html><html lang="vi"><meta charset="utf-8"><title>Thí điểm dự báo điểm nóng 24 giờ</title><style>body{font:16px system-ui;margin:32px}table{border-collapse:collapse}th,td{border:1px solid #ccc;padding:7px}</style><h1>Dự báo xác suất phát hiện điểm nóng 24 giờ</h1><p>'+html.escape(NOTICE)+'</p><p>Run '+out.name+'; '+str(len(grid))+' ô đất liền; '+str(len(frame))+' ô-ngày. Model chọn bằng validation: '+evaluation['selection']['selected_by_validation_brier']+'</p>'+table+'</html>',encoding='utf-8')
        if args.publish:
            state['stage']='publication'
            dump(out/'state.json',state)
            track_mlflow(out,report)
            url=publish(out,report,predictions)
            print('DASHBOARD',url,flush=True)
        state.update(status='published' if args.publish else 'validated',stage='complete')
        dump(out/'state.json',state)
        print('SELECTED',evaluation['selection']['selected_by_validation_brier'],flush=True)
        for name,m in evaluation['test'].items(): print('TEST',name,'Brier',round(m['brier'],6),'AP',round(m['average_precision'],6),flush=True)
        print('REPORT',out/'report.html',flush=True)
        return out
    except Exception as error:
        state.update(status='failed',error_type=type(error).__name__)
        dump(out/'state.json',state)
        raise


def resume_publication(run_id):
    out=ROOT/'data/wildfire'/str(uuid.UUID(run_id))
    report=json.loads((out/'report.json').read_text(encoding='utf-8'))
    for name,sha in report['files'].items():
        if Path(name).name!=name or digest(out/name)!=sha: raise ValueError('saved_run_hash_mismatch')
    if digest(out/'pipeline_source.py')!=report['code_sha256']: raise ValueError('saved_code_hash_mismatch')
    predictions=pd.read_parquet(out/'test_predictions.parquet')
    state={'run_id':out.name,'status':'running','stage':'publication'}
    dump(out/'state.json',state)
    try:
        if not (out/'mlflow.json').exists(): track_mlflow(out,report)
        url=publish(out,report,predictions)
        state.update(status='published',stage='complete')
        dump(out/'state.json',state)
        print('PUBLISHED',url,flush=True)
    except Exception as error:
        state.update(status='failed',error_type=type(error).__name__)
        dump(out/'state.json',state)
        raise


def infer(args):
    """Score a new target day using the frozen selected model, without its labels."""
    source=ROOT/'data/wildfire'/str(uuid.UUID(args.run))
    report=json.loads((source/'report.json').read_text(encoding='utf-8'))
    for name in ('grid.parquet','model.joblib'):
        if digest(source/name)!=report['files'][name]: raise ValueError('inference_input_hash_mismatch')
    origin=utc_day(args.origin)
    if origin < pd.Timestamp(report['evaluation']['split']['test']['end']):
        raise ValueError('inference_day_must_follow_held_out_test')
    grid=pd.read_parquet(source/'grid.parquet')
    fire,coverage,lineage=load_fire(ROOT,report['bbox'],origin-pd.DateOffset(days=8),origin)
    frame=build_grid_days(fire,coverage,grid,report['bbox'],report['step_degrees'],origin,origin)
    if not frame.feature_complete.all(): raise ValueError('inference_history_api_incomplete')
    # Labels and actual counts are deliberately absent from every inference output.
    bundle=joblib.load(source/'model.joblib')
    probability=calibrated_probability(bundle,frame)
    prediction=frame[['cell_id','origin_utc','target_end_utc','feature_data_end_utc','latitude','longitude','country_code']].copy()
    prediction['probability']=probability
    prediction['probability_pct']=100*probability
    prediction['model_id']=report['evaluation']['selection']['selected_by_validation_brier']
    prediction['retrospective_only']=True
    out=ROOT/'data/wildfire_predictions'/str(uuid.uuid4())
    out.mkdir(parents=True)
    prediction.to_parquet(out/'predictions.parquet',index=False)
    geo=[]
    half=report['step_degrees']/2
    records=json.loads(prediction.to_json(orient='records',date_format='iso'))
    for row in records:
        x,y=row['longitude'],row['latitude']
        geo.append({'type':'Feature','geometry':{'type':'Polygon','coordinates':[[[x-half,y-half],[x+half,y-half],[x+half,y+half],[x-half,y+half],[x-half,y-half]]]},'properties':row})
    dump(out/'predictions.geojson',{'type':'FeatureCollection','features':geo})
    dump(out/'report.json',{'prediction_id':out.name,'source_model_run':report['run_id'],
        'model_sha256':digest(source/'model.joblib'),'origin_utc':str(origin),'rows':len(prediction),
        'source_lineage':lineage,'target_labels_used':False,'deployment_ready':False,
        'probability_calibrated':report['evaluation']['probability_calibrated'],
        'note':NOTICE,'files':{n:digest(out/n) for n in ('predictions.parquet','predictions.geojson')}})
    print('PREDICTIONS',out,'cells',len(prediction),'no target labels used',flush=True)
    return out


def collect(args):
    """Optional explicit source refresh, reusing the existing Bronze ingestion contract."""
    from bounded_download import download
    from collect_month_context import chunks
    from collect_gold_sources import availability_rows
    from datetime import date
    bbox_values(args.bbox)
    start,end=date.fromisoformat(args.start),date.fromisoformat(args.end)
    if not 1 <= (end-start).days+1 <= 31: raise ValueError('collect_1_to_31_days_per_batch')
    env=dotenv_values(ROOT/'.env')
    with psycopg.connect(host='127.0.0.1',port=env.get('POSTGRES_PORT','55432'),user=env['POSTGRES_USER'],password=env['POSTGRES_PASSWORD'],dbname=env['POSTGRES_DB'],autocommit=True,connect_timeout=10) as conn:
        batch=Batch('NASA_FIRMS',conn,s3_client(),{'purpose':'wildfire_grid','bbox':args.bbox,'start_date':args.start,'end_date':args.end})
        try:
            body=download('https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/'+env['FIRMS_MAP_KEY']+'/all')
            available=availability_rows(body)
            batch.store('availability.txt',body,0,'text/plain','https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all',{})
            for product in PRODUCTS:
                if not available[product]['min_date']<=args.start<=args.end<=available[product]['max_date']:
                    raise ValueError('requested_fire_history_unavailable')
                for day,count in chunks(start,end):
                    params={'sensor':product,'bbox':args.bbox,'days':count,'start_date':str(day)}
                    body=download(f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{env["FIRMS_MAP_KEY"]}/{product}/{args.bbox}/{count}/{day}')
                    records=csv_count(body)
                    frame=pd.read_csv(io.BytesIO(body))
                    lo,hi=str(day),str(day+timedelta(days=count))
                    w,s,e,n=bbox_values(args.bbox)
                    if not ((frame.acq_date>=lo)&(frame.acq_date<hi)&frame.longitude.between(w,e)&frame.latitude.between(s,n)).all():
                        raise ValueError('response_date_or_bbox_mismatch')
                    batch.store(f'{product}-{day}-{count}days.csv',body,records,'text/csv',
                        'https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[BBOX]/[DAYS]/[DATE]',params)
        except Exception as error:
            batch.error('wildfire_collect',error)
        if batch.finish()!='succeeded': raise ValueError('wildfire_collection_failed')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    runner=sub.add_parser('run',help='Build, train, evaluate existing verified real FIRMS data')
    runner.add_argument('--bbox',default='103,8,109,23')
    runner.add_argument('--step',type=float,default=.5)
    runner.add_argument('--start',default='2026-07-20')
    runner.add_argument('--end',default='2026-10-10')
    runner.add_argument('--calibration-start',default='2026-09-01')
    runner.add_argument('--validation-start',default='2026-09-15')
    runner.add_argument('--test-start',default='2026-09-25')
    runner.add_argument('--boundary-run',default='035a7624-d829-40f8-b8c6-2871baa7ea20',help='Pinned existing boundary run UUID')
    runner.add_argument('--publish',action='store_true',help='Publish verified artifacts to S3, SQL, MLflow and Grafana')
    collector=sub.add_parser('collect',help='Fetch an explicit 1–31-day FIRMS batch, without synthetic data')
    collector.add_argument('--bbox',required=True)
    collector.add_argument('--start',required=True)
    collector.add_argument('--end',required=True)
    publisher=sub.add_parser('publish',help='Retry publication of a verified saved run without retraining')
    publisher.add_argument('--run',required=True)
    predictor=sub.add_parser('predict',help='Export probabilities/GeoJSON for a day after test; frozen model, no labels')
    predictor.add_argument('--run',required=True)
    predictor.add_argument('--origin',required=True,help='Target UTC date; needs verified FIRMS history from origin-8d through origin-2d')
    args=parser.parse_args()
    if args.command=='collect': collect(args)
    elif args.command=='publish': resume_publication(args.run)
    elif args.command=='predict': infer(args)
    else: run(args)


if __name__=='__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    try: main()
    except Exception as error:
        print('FAIL wildfire pipeline:',type(error).__name__,str(error) if isinstance(error,ValueError) else '',flush=True)
        raise SystemExit(1)
