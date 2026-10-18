"""Reproducible retrospective t+3h pilot with purged global time splits."""
import argparse
import hashlib
import html
import importlib.metadata
import json
import math
import sys
import uuid
from pathlib import Path

import joblib
import mlflow
import numpy as np
import pandas as pd
from dotenv import dotenv_values
from mlflow import MlflowClient
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder
from xgboost import XGBRegressor

from ingest import ROOT

HISTORY = ['pm25_ugm3', 'pm25_lag_1h', 'pm25_lag_3h', 'pm25_mean_24h',
           'hour_sin', 'hour_cos', 'dow_sin', 'dow_cos']
WEATHER = ['temperature_c', 'humidity_pct', 'precipitation_mm', 'wind_speed_ms', 'wind_sin', 'wind_cos']
FIRE = ['fire_detections_25km_24h', 'fire_detections_50km_24h', 'fire_detections_100km_24h',
        'frp_sum_100km_24h', 'nearest_detection_encoded', 'has_detection_100km']
FEATURES = {'history': HISTORY, 'weather': HISTORY+WEATHER, 'weather_fire': HISTORY+WEATHER+FIRE}
CONFIGS = {'RF': [{'n_estimators': 200, 'max_depth': 6, 'min_samples_leaf': 5},
                  {'n_estimators': 200, 'max_depth': 10, 'min_samples_leaf': 2}],
           'XGB': [{'n_estimators': 200, 'max_depth': 3, 'learning_rate': 0.05},
                   {'n_estimators': 300, 'max_depth': 5, 'learning_rate': 0.05}]}


def split_time(frame, start, val_start, test_start, end):
    origin, target = frame.feature_cutoff_utc, frame.target_period_end_utc
    masks = {'train': (origin >= start) & (origin < val_start) & (target < val_start),
             'validation': (origin >= val_start) & (origin < test_start) & (target < test_start),
             'test': (origin >= test_start) & (origin < end) & (target <= end),
             'refit': (origin >= start) & (origin < test_start) & (target < test_start)}
    return {name: frame.loc[mask].copy() for name, mask in masks.items()}


def features(frame):
    result = frame.copy()
    hour = result.feature_cutoff_utc.dt.hour
    dow = result.feature_cutoff_utc.dt.dayofweek
    result['hour_sin'], result['hour_cos'] = np.sin(2*np.pi*hour/24), np.cos(2*np.pi*hour/24)
    result['dow_sin'], result['dow_cos'] = np.sin(2*np.pi*dow/7), np.cos(2*np.pi*dow/7)
    radians = np.deg2rad(result.wind_direction_deg)
    result['wind_sin'], result['wind_cos'] = np.sin(radians), np.cos(radians)
    result['has_detection_100km'] = result.fire_detections_100km_24h.gt(0).astype(int)
    # Null means no returned detection within the bounded 100km search, not an unknown distance.
    result['nearest_detection_encoded'] = result.nearest_detection_km_within_100km_24h.fillna(101.)
    return result


def metrics(frame, prediction):
    actual = frame.target_pm25_3h.to_numpy()
    prediction = np.asarray(prediction, dtype=float)
    if len(actual) == 0 or len(actual) != len(prediction) or not np.isfinite(prediction).all():
        raise ValueError('invalid_metric_sample')
    per_station = []
    for station in sorted(frame.station_id.unique()):
        mask = frame.station_id.eq(station).to_numpy()
        per_station.append({'station_id': station, 'rows': int(mask.sum()),
                            'mae': float(mean_absolute_error(actual[mask], prediction[mask])),
                            'rmse': float(math.sqrt(mean_squared_error(actual[mask], prediction[mask])))})
    return {'rows': len(actual), 'mae': float(mean_absolute_error(actual,prediction)),
            'rmse': float(math.sqrt(mean_squared_error(actual,prediction))),
            'r2': float(r2_score(actual,prediction)),
            'macro_mae': float(np.mean([item['mae'] for item in per_station])), 'by_station': per_station}


def pipeline(family, feature_set, config):
    numeric = FEATURES[feature_set]
    preprocessing = ColumnTransformer([('numeric', 'passthrough', numeric),
        ('station', OneHotEncoder(handle_unknown='ignore', sparse_output=False), ['station_id'])], remainder='drop')
    if family == 'RF':
        model = RandomForestRegressor(**config, random_state=42, n_jobs=4)
    else:
        model = XGBRegressor(**config, random_state=42, n_jobs=4, objective='reg:squarederror',
                             tree_method='hist', subsample=0.8, colsample_bytree=0.9)
    return Pipeline([('preprocess',preprocessing),('regressor',model)])


def predict(model, frame):
    return frame.pm25_ugm3.to_numpy() if model is None else np.maximum(0,model.predict(frame))


def scalar_metrics(client, run_id, prefix, value):
    for key in ('mae','rmse','r2','macro_mae','rows'):
        client.log_metric(run_id,prefix+'_'+key,float(value[key]))


def summary_html(report, predictions):
    rows = [{'Mô hình': r['model_id'], 'Validation MAE TB trạm': r['validation']['macro_mae'],
             'Test MAE': r['test']['mae'], 'Test RMSE': r['test']['rmse'],
             'Test MAE TB trạm': r['test']['macro_mae']} for r in report['evaluated_models']]
    table = pd.DataFrame(rows).round(3).to_html(index=False)
    return f'''<!doctype html><html lang="vi"><meta charset="utf-8"><title>Đánh giá PM2.5 t+3 giờ</title>
<style>body{{font:16px system-ui;margin:40px auto;max-width:1150px;padding:20px;color:#1d2939}}table{{border-collapse:collapse;width:100%}}th,td{{padding:10px;border:1px solid #d0d5dd}}th{{background:#eef3f8}}.note{{background:#fff4db;padding:18px;border-radius:8px}}</style>
<h1>Đánh giá hồi cứu PM2.5 trước 3 giờ</h1>
<p>Chọn theo validation: <strong>{html.escape(report['selected_by_validation'])}</strong>. Đơn vị MAE/RMSE: µg/m³; nhỏ hơn là tốt hơn.</p>
{table}<p>Test: {report['split']['test']['rows']} dòng. Tất cả mô hình và baseline dùng cùng các dòng test.</p>
<h2>Đóng góp của đặc trưng cháy</h2>{pd.DataFrame(report['fire_ablation']).round(3).to_html(index=False)}
<p>Chênh lệch dương nghĩa thêm đặc trưng cháy làm giảm MAE trong mẫu test này. Hai biến thể trong mỗi cặp dùng cùng cấu hình và tập dòng.</p>
<div class="note">Đây là thử nghiệm hồi cứu trên 30 ngày và ba trạm đã biết. ERA5 có độ trễ công bố; FIRMS lịch sử chưa được kiểm chứng đã có tại thời điểm dự báo.
Hai trạm Việt Nam dùng AirGradient, chưa có đối chứng hiệu chuẩn trong dự án. Kết quả không chứng minh khả năng dự báo trực tiếp hoặc khái quát theo mùa/trạm mới.</div>
<h2>Quy tắc đánh giá</h2><p>Chia theo mốc thời gian chung cho mọi trạm, không xáo trộn. Loại nhãn chạm/vượt đầu tập tiếp theo.
Chọn cấu hình và mô hình bằng MAE trung bình đều giữa các trạm trên validation; khóa lựa chọn trước khi xem test.
Sau đó fit lại trên lịch sử trước test với nhãn đã hoàn tất. Baseline persistence dự báo bằng PM2.5 của giờ vừa đo.</p>
<p>Đặc trưng dùng danh sách cho phép rõ ràng; nhãn tương lai, mã batch và thời gian công bố không nằm trong đầu vào.
Không nội suy PM2.5; khoảng cách null vì không có phát hiện trong 100km được mã hóa 101 kèm cờ có phát hiện.</p>
<p>Run MLflow: <a href="{html.escape(report['mlflow_url'])}">Mở kết quả MLflow</a>.</p></html>'''


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--gold-run', default='fed99f53-6a42-4754-8aaa-72820075f344')
    args = parser.parse_args()
    gold_dir = ROOT/'data/gold'/str(uuid.UUID(args.gold_run))
    source_report = json.loads((gold_dir/'report.json').read_text(encoding='utf-8'))
    if source_report.get('source_gold_runs'):
        raise ValueError('expanded_gold_requires_new_evaluation_protocol_not_30_day_pilot')
    path = gold_dir/'station_hour_features.parquet'
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != source_report['files'][0]['sha256']:
        raise ValueError('gold_checksum_mismatch')
    raw = pd.read_parquet(path)
    if raw.is_synthetic.any() or raw.has_flags.any() or not raw.feature_row_complete.all():
        raise ValueError('input_quality_gate_failed')
    target_ends = raw.feature_cutoff_utc.map(lambda t:pd.Timestamp(t.value+10_800_000_000_000,tz='UTC'))
    if not (raw.target_period_end_utc == target_ends).all():
        raise ValueError('invalid_target_horizon')
    frame = features(raw.loc[raw.complete_model_row].copy()).sort_values(['feature_cutoff_utc','station_id']).reset_index(drop=True)
    if frame[HISTORY+WEATHER+FIRE].isna().any().any() or not np.isfinite(frame[HISTORY+WEATHER+FIRE].to_numpy()).all():
        raise ValueError('nonfinite_training_features')
    if frame.duplicated(['sensor_id','observed_at']).any():
        raise ValueError('duplicate_training_key')
    start = pd.Timestamp(source_report['start_utc']).normalize()
    val_start,test_start,end = [pd.Timestamp(start.value+days*86_400_000_000_000,tz='UTC') for days in (18,24,30)]
    parts = split_time(frame,start,val_start,test_start,end)
    for name, sample in parts.items():
        if len(sample) < 50 or sample.station_id.nunique() != frame.station_id.nunique():
            raise ValueError('insufficient_'+name)
    if not (parts['train'].target_period_end_utc.max() < parts['validation'].feature_cutoff_utc.min()
            and parts['validation'].target_period_end_utc.max() < parts['test'].feature_cutoff_utc.min()
            and parts['refit'].target_period_end_utc.max() < parts['test'].feature_cutoff_utc.min()):
        raise ValueError('split_label_leakage')
    env = dotenv_values(ROOT/'.env')
    uri = f'http://127.0.0.1:{env.get("MLFLOW_PORT","5000")}'
    mlflow.set_tracking_uri(uri)
    client = MlflowClient(tracking_uri=uri)
    name = 'wildfire-pm25-retrospective-3h'
    experiment = client.get_experiment_by_name(name)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(name)
    evaluation_id = str(uuid.uuid4())
    output = ROOT/'data/evaluation'/evaluation_id
    output.mkdir(parents=True)
    parent = client.create_run(experiment_id,tags={'mlflow.runName': '30-day-pilot-'+evaluation_id[:8],
               'purpose':'retrospective-pilot','is_synthetic':'false','deployment_ready':'false','gold_run':args.gold_run})
    parent_id = parent.info.run_id
    report = {'evaluation_id':evaluation_id,'gold_run':args.gold_run,'gold_sha256':digest,
              'created_at':pd.Timestamp.now(tz='UTC').isoformat(),'evaluation_scope':'retrospective_pilot',
              'deployment_ready':False,'mlflow_parent_run_id':parent_id,
              'mlflow_url':uri+f'/#/experiments/{experiment_id}/runs/{parent_id}',
              'selection_metric':'validation macro MAE (equal weight per station)',
              'boundaries_utc': {'start':str(start),'validation_start':str(val_start),'test_start':str(test_start),'end':str(end)},
              'feature_sets':FEATURES, 'versions':{package:importlib.metadata.version(package) for package in
                            ['pandas','numpy','scikit-learn','xgboost','mlflow-skinny','joblib']},
              'input_rows':len(raw),'eligible_rows':len(frame),'split':{},'evaluated_models':[],'fire_ablation':[]}
    for part, sample in parts.items():
        report['split'][part] = {'rows':len(sample),'first_origin':str(sample.feature_cutoff_utc.min()),
            'last_origin':str(sample.feature_cutoff_utc.max()),'last_target_end':str(sample.target_period_end_utc.max()),
            'by_station':{str(k):int(v) for k,v in sample.groupby('station_id').size().items()}}
    active_runs = []
    try:
        candidates = []
        def candidate(family, feature_set, config, index):
            model_id = f'{family}_{feature_set}_{index}'
            run = client.create_run(experiment_id,tags={'mlflow.runName':model_id,'mlflow.parentRunId':parent_id,
                  'purpose':'retrospective-pilot','is_synthetic':'false','phase':'validation','deployment_ready':'false'})
            run_id = run.info.run_id
            active_runs.append(run_id)
            for key,value in {'family':family,'feature_set':feature_set,'seed':42,'horizon_hours':3,
                               'gold_run':args.gold_run,**config}.items():
                client.log_param(run_id,key,str(value))
            model = None if family == 'persistence' else pipeline(family,feature_set,config)
            if model is not None:
                model.fit(parts['train'],parts['train'].target_pm25_3h)
            validation = metrics(parts['validation'],predict(model,parts['validation']))
            scalar_metrics(client,run_id,'validation',validation)
            result = {'model_id':model_id,'family':family,'feature_set':feature_set,'config':config,
                      'run_id':run_id,'validation':validation}
            candidates.append(result)
            print(f'VALIDATION {model_id}: macro_MAE={validation["macro_mae"]:.4f}',flush=True)
            return result
        baseline = candidate('persistence','history',{},0)
        finalists = [baseline]
        for family in ('RF','XGB'):
            for feature_set in ('history','weather'):
                grid = [candidate(family,feature_set,config,i) for i,config in enumerate(CONFIGS[family])]
                best = min(grid,key=lambda item:(item['validation']['macro_mae'],item['model_id']))
                finalists.append(best)
                if feature_set == 'weather':
                    finalists.append(candidate(family,'weather_fire',best['config'],0))
        selected = min(finalists,key=lambda item:(item['validation']['macro_mae'],item['model_id']))
        selection = {'selected_by_validation':selected['model_id'],'candidates':candidates,
                     'finalists':[item['model_id'] for item in finalists], 'test_used_for_selection':False}
        (output/'selection_locked_before_test.json').write_text(json.dumps(selection,indent=2),encoding='utf-8')
        client.log_artifact(parent_id,str(output/'selection_locked_before_test.json'))
        report['selected_by_validation'] = selected['model_id']
        predictions = []
        for result in finalists:
            model = None if result['family']=='persistence' else pipeline(result['family'],result['feature_set'],result['config'])
            folder = output/result['model_id']
            folder.mkdir()
            if model is not None:
                model.fit(parts['refit'],parts['refit'].target_pm25_3h)
                model_path = folder/'model.joblib'
                joblib.dump(model,model_path)
                restored = joblib.load(model_path)
                np.testing.assert_allclose(predict(model,parts['test']),predict(restored,parts['test']),rtol=1e-6)
                client.log_artifact(result['run_id'],str(model_path),'model')
                importance = pd.DataFrame({'feature':model.named_steps['preprocess'].get_feature_names_out(),
                                           'importance':model.named_steps['regressor'].feature_importances_})
                importance.sort_values('importance',ascending=False).to_csv(folder/'feature_importance.csv',index=False)
                client.log_artifact(result['run_id'],str(folder/'feature_importance.csv'),'model')
            predicted = predict(model,parts['test'])
            result['test'] = metrics(parts['test'],predicted)
            scalar_metrics(client,result['run_id'],'test',result['test'])
            client.set_tag(result['run_id'],'phase','test_after_validation_lock')
            client.set_tag(result['run_id'],'selected_by_validation',str(result['model_id']==selected['model_id']).lower())
            test = parts['test'][['station_id','sensor_id','observed_at','feature_cutoff_utc','target_period_end_utc','target_pm25_3h']].copy()
            test['target_observed_at'] = test.observed_at.map(lambda t:pd.Timestamp(t.value+10_800_000_000_000,tz='UTC'))
            test['predicted_pm25_3h'] = predicted
            test['model_id'],test['evaluation_id'],test['mlflow_run_id'] = result['model_id'],evaluation_id,result['run_id']
            test.to_parquet(folder/'test_predictions.parquet',index=False)
            client.log_artifact(result['run_id'],str(folder/'test_predictions.parquet'),'evaluation')
            client.log_dict(result['run_id'],{'validation':result['validation'],'test':result['test']},'evaluation/metrics.json')
            predictions.append(test)
            report['evaluated_models'].append(result)
            print(f'TEST {result["model_id"]}: MAE={result["test"]["mae"]:.4f}, macro_MAE={result["test"]["macro_mae"]:.4f}',flush=True)
        for family in ('RF','XGB'):
            no_fire = next(r for r in finalists if r['family']==family and r['feature_set']=='weather')
            with_fire = next(r for r in finalists if r['family']==family and r['feature_set']=='weather_fire')
            report['fire_ablation'].append({'family':family,'test_macro_mae_without_fire':no_fire['test']['macro_mae'],
                    'test_macro_mae_with_fire':with_fire['test']['macro_mae'],
                    'mae_reduction_with_fire':no_fire['test']['macro_mae']-with_fire['test']['macro_mae'],
                    'same_hyperparameters':no_fire['config']==with_fire['config']})
        combined = pd.concat(predictions,ignore_index=True)
        combined.to_parquet(output/'test_predictions.parquet',index=False)
        pd.testing.assert_frame_equal(combined,pd.read_parquet(output/'test_predictions.parquet'))
        (output/'split_manifest.json').write_text(json.dumps({'boundaries':report['boundaries_utc'],'split':report['split']},indent=2),encoding='utf-8')
        (output/'report.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        (output/'report.html').write_text(summary_html(report,combined),encoding='utf-8')
        for artifact in ('report.json','report.html','split_manifest.json','test_predictions.parquet'):
            client.log_artifact(parent_id,str(output/artifact),'evaluation')
        client.log_artifact(parent_id,str(Path(__file__)), 'reproducibility')
        client.log_artifact(parent_id,str(gold_dir/'report.json'),'reproducibility')
        # Verify one real report artifact can be retrieved through the MLflow artifact service.
        download = output/'artifact_roundtrip'
        download.mkdir()
        restored = client.download_artifacts(parent_id,'evaluation/report.json',str(download))
        if Path(restored).read_bytes() != (output/'report.json').read_bytes():
            raise ValueError('mlflow_report_artifact_mismatch')
        for run_id in active_runs:
            client.set_terminated(run_id)
        client.set_terminated(parent_id)
        print(f'EVALUATION {evaluation_id} selected={selected["model_id"]}',flush=True)
        print(f'REPORT {output/"report.html"}',flush=True)
        print(f'MLFLOW {report["mlflow_url"]}',flush=True)
    except Exception:
        for run_id in active_runs:
            client.set_terminated(run_id,status='FAILED')
        client.set_terminated(parent_id,status='FAILED')
        raise


if __name__=='__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    try:
        main()
    except Exception as error:
        print(f'FAIL evaluation: {type(error).__name__}',flush=True)
        raise SystemExit(1)
