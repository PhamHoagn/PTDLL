"""Expose held-out historical evaluation in SQL and a clearly labeled Grafana page."""
import copy
import json
import sys

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from grafana_dashboard import DS, panel, session, verify
from ingest import ROOT

UID = 'ptdll-evaluation-v1'
BASELINE = 'persistence_history_0'
CASE_NAME = "CASE m->>'family' WHEN 'persistence' THEN 'Giữ nguyên PM2.5 gần nhất' ELSE (m->>'family') || CASE m->>'feature_set' WHEN 'history' THEN ' · PM2.5 quá khứ' WHEN 'weather' THEN ' · PM2.5 + ERA5' ELSE ' · PM2.5 + ERA5 + cháy' END END"
LATEST = '(SELECT evaluation_id FROM analytics.evaluation_run ORDER BY created_at DESC,evaluation_id DESC LIMIT 1)'

DDL = '''CREATE TABLE IF NOT EXISTS analytics.evaluation_run (
 evaluation_id uuid PRIMARY KEY, gold_run uuid NOT NULL REFERENCES analytics.gold_run(run_id),
 created_at timestamptz NOT NULL, report jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.evaluation_prediction (
 evaluation_id uuid NOT NULL REFERENCES analytics.evaluation_run(evaluation_id), model_id text NOT NULL,
 station_id text NOT NULL,sensor_id text NOT NULL,feature_cutoff_utc timestamptz NOT NULL,
 target_observed_at timestamptz NOT NULL,actual_pm25 double precision NOT NULL,
 predicted_pm25 double precision NOT NULL CHECK(predicted_pm25 >= 0),
 PRIMARY KEY(evaluation_id,model_id,sensor_id,feature_cutoff_utc)
);
CREATE OR REPLACE VIEW analytics.latest_evaluation_prediction AS
 SELECT * FROM analytics.evaluation_prediction
 WHERE evaluation_id=(SELECT evaluation_id FROM analytics.evaluation_run ORDER BY created_at DESC,evaluation_id DESC LIMIT 1);
'''


def build(report,stations):
    selected = report['selected_by_validation']
    chosen=next(item for item in report['evaluated_models'] if item['model_id']==selected)
    base=next(item for item in report['evaluated_models'] if item['family']=='persistence')
    selected_name=('Giữ nguyên PM2.5 gần nhất' if chosen['family']=='persistence' else chosen['family']+' · '+
                   {'history':'PM2.5 quá khứ','weather':'PM2.5 + ERA5','weather_fire':'PM2.5 + ERA5 + cháy'}[chosen['feature_set']])
    test_from=pd.Timestamp(report['boundaries_utc']['test_start'])
    test_to=pd.Timestamp(pd.Timestamp(report['boundaries_utc']['end']).value-86_400_000_000_000,tz='UTC')
    verdict='Mô hình chưa vượt baseline trên test.' if chosen['test']['macro_mae']>=base['test']['macro_mae'] else 'Mô hình có MAE trung bình trạm thấp hơn baseline trong mẫu test này.'
    default_station='openaq:3276359' if 'openaq:3276359' in stations else stations[0]
    data = panel(1,'Đánh giá dự báo PM2.5 trước 3 giờ · tập test lịch sử','text',0,0,24,4)
    data['options'] = {'mode':'markdown','content':
        f'**Thử nghiệm hồi cứu · {test_from:%d/%m/%Y} – {test_to:%d/%m/%Y} UTC · Chưa triển khai dự báo trực tiếp.**  \n'
        f'Mô hình được chọn bằng validation: **{selected_name}**. {verdict} '
        'Các đường dự báo dưới đây được tính từ lịch sử đã khóa, không phải dự báo đang phát ra theo thời gian thực.  \n'
        'Chọn trạm và mô hình để xem đường biểu diễn. Bảng chỉ số luôn tính trên toàn bộ tập test đã cố định.'}
    model_query = f"SELECT m->>'model_id' AS __value,{CASE_NAME} AS __text FROM analytics.evaluation_run r,jsonb_array_elements(r.report->'evaluated_models') m WHERE r.evaluation_id={LATEST} ORDER BY 2"
    station_query = f'''SELECT DISTINCT p.station_id AS __value,s->>'station_name' AS __text
      FROM analytics.latest_evaluation_prediction p
      JOIN analytics.evaluation_run r ON r.evaluation_id=p.evaluation_id
      JOIN analytics.gold_run g ON g.run_id=r.gold_run,
      jsonb_array_elements(g.report->'station_sources') s WHERE s->>'station_id'=p.station_id ORDER BY 2'''
    plot_sql = f'''WITH subset AS (SELECT * FROM analytics.latest_evaluation_prediction WHERE station_id IN (${{station:sqlstring}})),
      bounds AS (SELECT min(target_observed_at) lo,max(target_observed_at) hi FROM analytics.latest_evaluation_prediction),
      hours AS (SELECT generate_series(lo,hi,interval '1 hour') time FROM bounds)
      SELECT g.time, 'Thực đo' AS metric,a.actual_pm25 AS value FROM hours g LEFT JOIN subset a
       ON a.target_observed_at=g.time AND a.model_id='{BASELINE}'
       WHERE g.time>=to_timestamp(${{__from}}/1000.0) AND g.time<to_timestamp(${{__to}}/1000.0)
      UNION ALL
      SELECT g.time,'Giữ nguyên PM2.5 gần nhất',a.predicted_pm25 FROM hours g LEFT JOIN subset a
       ON a.target_observed_at=g.time AND a.model_id='{BASELINE}'
       WHERE g.time>=to_timestamp(${{__from}}/1000.0) AND g.time<to_timestamp(${{__to}}/1000.0)
      UNION ALL
      SELECT g.time,'Mô hình đang chọn',a.predicted_pm25 FROM hours g LEFT JOIN subset a
       ON a.target_observed_at=g.time AND a.model_id IN (${{model:sqlstring}})
       WHERE g.time>=to_timestamp(${{__from}}/1000.0) AND g.time<to_timestamp(${{__to}}/1000.0)
      ORDER BY 1,2'''
    plot = panel(2,'Thực đo & dự báo trên tập test · µg/m³','timeseries',0,4,24,11,plot_sql,'suffix: µg/m³',
                 'Trục thời gian là đầu giờ mục tiêu UTC. Dự báo được tạo trước cuối giờ mục tiêu 3 giờ. Khoảng trống là giờ không có mẫu test đủ điều kiện; không nội suy.')
    table_sql = f'''SELECT {CASE_NAME} AS "Mô hình",
      CASE WHEN m->>'model_id'=r.report->>'selected_by_validation' THEN 'Chọn bằng validation' ELSE '' END AS "Lựa chọn đã khóa",
      (m->'validation'->>'macro_mae')::float AS "Validation MAE TB trạm",
      (m->'test'->>'mae')::float AS "Test MAE",(m->'test'->>'rmse')::float AS "Test RMSE",
      (m->'test'->>'macro_mae')::float AS "Test MAE TB trạm",(m->'test'->>'rows')::int AS "Số mẫu test"
      FROM analytics.evaluation_run r,jsonb_array_elements(r.report->'evaluated_models') m
      WHERE r.evaluation_id={LATEST} ORDER BY (m->'test'->>'macro_mae')::float'''
    table = panel(3,'So sánh mô hình · toàn bộ tập test · MAE/RMSE nhỏ hơn tốt hơn','table',0,15,24,9,table_sql)
    table['fieldConfig']['defaults']['decimals']=3
    table['options']={'showHeader':True,'cellHeight':'md','footer':{'show':False}}
    per_station = f'''SELECT s->>'station_id' AS "Trạm",{CASE_NAME} AS "Mô hình",
      (s->>'rows')::int AS "Số mẫu",(s->>'mae')::float AS "MAE",(s->>'rmse')::float AS "RMSE"
      FROM analytics.evaluation_run r,jsonb_array_elements(r.report->'evaluated_models') m,
      jsonb_array_elements(m->'test'->'by_station') s
      WHERE r.evaluation_id={LATEST} AND (m->>'model_id' IN (${{model:sqlstring}}) OR m->>'model_id'='{BASELINE}')
      ORDER BY 1,2'''
    station_table = panel(4,'Sai số theo từng trạm · toàn bộ tập test','table',0,24,24,8,per_station)
    station_table['fieldConfig']['defaults']['decimals']=3
    station_table['options']={'showHeader':True,'cellHeight':'md','footer':{'show':False}}
    footer = panel(5,'Diễn giải kết quả','text',0,32,24,5)
    footer['options']={'mode':'markdown','content':
        f'**Baseline:** MAE {base["test"]["mae"]:.3f} µg/m³. **Lựa chọn từ validation:** MAE {chosen["test"]["mae"]:.3f} µg/m³. '
        f'MAE trung bình đều giữa các trạm tương ứng {base["test"]["macro_mae"]:.3f} và {chosen["test"]["macro_mae"]:.3f} µg/m³. {verdict}  \n'
        'Chênh lệch MAE trung bình trạm khi thêm cháy (không cháy trừ có cháy): '+
        '; '.join(f'{item["family"]}: {item["mae_reduction_with_fire"]:.3f} µg/m³' for item in report['fire_ablation'])+'. '
        'chưa đủ kết luận hiệu quả ổn định. Không lựa chọn lại mô hình dựa trên test này.  \n'
        '**Giới hạn:** 30 ngày, ba trạm đã biết; hai trạm AirGradient chưa đối chứng hiệu chuẩn. ERA5/FIRMS lịch sử chưa kiểm chứng sẵn có tại thời điểm dự báo. '
        f'[Kết quả và mô hình trong MLflow]({report["mlflow_url"]})'}
    start,end=report['boundaries_utc']['test_start'],report['boundaries_utc']['end']
    return {'uid':UID,'title':'PTDLL · Đánh giá dự báo hồi cứu','schemaVersion':41,'version':0,'editable':True,
            'tags':['ptdll-managed','đánh giá','hồi cứu'],'timezone':'utc','refresh':'',
            'time':{'from':pd.Timestamp(start).isoformat(),'to':pd.Timestamp(end).isoformat()},
            'panels':[data,plot,table,station_table,footer],
            'links':[{'title':'Dữ liệu quan sát','type':'link','url':'/d/ptdll-history-v1','targetBlank':False}],
            'templating':{'list':[
                {'name':'station','label':'Trạm','type':'query','datasource':DS,'query':station_query,'definition':station_query,
                 'refresh':1,'multi':False,'includeAll':False,'options':[],
                 'current':{'text':'CMT8' if default_station=='openaq:3276359' else default_station,'value':default_station}},
                {'name':'model','label':'Mô hình thử nghiệm','type':'query','datasource':DS,'query':model_query,'definition':model_query,
                 'refresh':1,'multi':False,'includeAll':False,'options':[],
                 'current':{'text':selected_name,'value':selected}}]}}


def main():
    path=max((ROOT/'data/evaluation').glob('*/report.json'),key=lambda p:p.stat().st_mtime)
    report=json.loads(path.read_text(encoding='utf-8'))
    predictions=pd.read_parquet(path.parent/'test_predictions.parquet')
    for model in report['evaluated_models']:
        data=predictions.loc[predictions.model_id.eq(model['model_id'])]
        mae=float((data.target_pm25_3h-data.predicted_pm25_3h).abs().mean())
        if len(data)!=model['test']['rows'] or abs(mae-model['test']['mae'])>1e-9:
            raise ValueError('prediction_metrics_do_not_match_report')
    client,url,env=session()
    ds=client.get(url+'/api/datasources/uid/'+DS['uid'],timeout=15); ds.raise_for_status()
    DS['type']=ds.json()['type']
    records=[(report['evaluation_id'],r.model_id,r.station_id,r.sensor_id,r.feature_cutoff_utc.to_pydatetime(),
              r.target_observed_at.to_pydatetime(),float(r.target_pm25_3h),float(r.predicted_pm25_3h)) for r in predictions.itertuples()]
    with psycopg.connect(host='127.0.0.1',port=env.get('POSTGRES_PORT','55432'),user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'],dbname=env['POSTGRES_DB'],connect_timeout=10) as conn:
        conn.execute(DDL)
        old=conn.execute('SELECT report FROM analytics.evaluation_run WHERE evaluation_id=%s',(report['evaluation_id'],)).fetchone()
        if old and old[0]!=report:
            raise ValueError('evaluation_version_content_differs')
        conn.execute('INSERT INTO analytics.evaluation_run VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                     (report['evaluation_id'],report['gold_run'],report['created_at'],Jsonb(report)))
        with conn.cursor() as cursor:
            cursor.executemany('INSERT INTO analytics.evaluation_prediction VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',records)
        restored=conn.execute('SELECT evaluation_id::text,model_id,station_id,sensor_id,feature_cutoff_utc,target_observed_at,actual_pm25,predicted_pm25 FROM analytics.evaluation_prediction WHERE evaluation_id=%s',
                              (report['evaluation_id'],)).fetchall()
        if sorted(restored)!=sorted(records):
            raise ValueError('evaluation_postgres_roundtrip_mismatch')
    dashboard=build(report,sorted(predictions.station_id.unique()))
    for p in dashboard['panels']:
        for target in p.get('targets',[]):
            target['rawSql']=target['rawSql'].replace('${model:sqlstring}',"'"+report['selected_by_validation']+"'")
    checks=verify(client,url,dashboard,['openaq:3276359'],pd.Timestamp(report['boundaries_utc']['test_start']),pd.Timestamp(report['boundaries_utc']['end']))
    # Restore the variable after verification so the page remains interactive.
    dashboard=build(report,sorted(predictions.station_id.unique()))
    existing=client.get(url+f'/api/dashboards/uid/{UID}',timeout=15)
    if existing.status_code==200:
        previous=existing.json()
        if 'ptdll-managed' not in previous['dashboard'].get('tags',[]):
            raise ValueError('existing_evaluation_dashboard_not_owned')
        backup=ROOT/'backups/grafana'; backup.mkdir(parents=True,exist_ok=True)
        (backup/f'{UID}-v{previous["dashboard"]["version"]}.json').write_text(json.dumps(previous,ensure_ascii=False,indent=2),encoding='utf-8')
        dashboard['id']=previous['dashboard']['id']; dashboard['version']=previous['dashboard']['version']
    elif existing.status_code!=404:
        existing.raise_for_status()
    response=client.post(url+'/api/dashboards/db',json={'dashboard':dashboard,'overwrite':False,'message':'PTDLL retrospective held-out evaluation'},timeout=30)
    response.raise_for_status()
    saved=client.get(url+f'/api/dashboards/uid/{UID}',timeout=15); saved.raise_for_status()
    if len(saved.json()['dashboard']['panels'])!=len(dashboard['panels']):
        raise ValueError('saved_evaluation_dashboard_mismatch')
    historical=client.get(url+'/api/dashboards/uid/ptdll-history-v1',timeout=15)
    if historical.status_code==200:
        previous=historical.json()
        if 'ptdll-managed' in previous['dashboard'].get('tags',[]):
            old_dashboard=previous['dashboard']
            links=old_dashboard.setdefault('links',[])
            if not any(link.get('url')=='/d/'+UID for link in links):
                backup=ROOT/'backups/grafana'; backup.mkdir(parents=True,exist_ok=True)
                (backup/f'ptdll-history-v1-v{old_dashboard["version"]}.json').write_text(json.dumps(previous,ensure_ascii=False,indent=2),encoding='utf-8')
                links.append({'title':'Đánh giá dự báo hồi cứu','type':'link','url':'/d/'+UID,'targetBlank':False})
                updated=client.post(url+'/api/dashboards/db',json={'dashboard':old_dashboard,'overwrite':False,
                                    'folderUid':previous['meta'].get('folderUid',''),
                                    'message':'PTDLL: add navigation to held-out evaluation'},timeout=30)
                updated.raise_for_status()
    folder=ROOT/'dashboards'; folder.mkdir(exist_ok=True)
    (folder/'ptdll-evaluation.json').write_text(json.dumps(dashboard,ensure_ascii=False,indent=2),encoding='utf-8')
    result={'url':url+response.json()['url'],'evaluation_id':report['evaluation_id'],'prediction_rows':len(restored),'query_checks':checks}
    (folder/'evaluation-verification.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    print(json.dumps(result,indent=2))


if __name__=='__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    try:
        main()
    except Exception as error:
        print(f'FAIL publish evaluation: {type(error).__name__}')
        raise SystemExit(1)
