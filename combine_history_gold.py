"""Ghép các Gold không chồng thời gian, tính lại lag/target qua biên tháng."""
import argparse
import hashlib
import html
import json
import uuid
from datetime import date, timedelta

import pandas as pd

from build_gold import add_pm25_history
from ingest import ROOT
from prepare_common_window import exact_target
from storage_admin import client


def combine(frames, start, end):
    frame = pd.concat(frames, ignore_index=True)
    if frame.empty or frame.duplicated(['sensor_id', 'observed_at']).any():
        raise ValueError('empty_or_overlapping_gold')
    if (frame.observed_at.lt(start) | frame.observed_at.ge(end)).any():
        raise ValueError('gold_outside_explicit_window')
    if frame.is_synthetic.any() or not frame.feature_row_complete.all():
        raise ValueError('gold_quality_gate_failed')
    if {'latitude','longitude','station_id'}.issubset(frame.columns) and (frame.groupby('sensor_id')[['latitude','longitude','station_id']].nunique() > 1).any().any():
        raise ValueError('station_metadata_changed_between_windows')
    # Do not preserve missing labels/history artificially introduced at month boundaries.
    frame = frame.drop(columns=['target_pm25_3h', 'pm25_lag_1h', 'pm25_lag_3h',
        'pm25_mean_24h', 'pm25_valid_hours_24h', 'complete_model_row', 'has_exact_3h_target'], errors='ignore')
    frame = add_pm25_history(exact_target(frame))
    frame['has_exact_3h_target'] = frame.target_pm25_3h.notna()
    frame['complete_model_row'] = frame[['pm25_lag_1h', 'pm25_lag_3h', 'pm25_mean_24h', 'target_pm25_3h']].notna().all(axis=1) & frame.feature_row_complete
    return frame.sort_values(['observed_at', 'sensor_id']).reset_index(drop=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gold-run', type=uuid.UUID, action='append', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True, help='Ngày cuối, tính cả ngày này (UTC)')
    args = parser.parse_args()
    start = pd.Timestamp(date.fromisoformat(args.start), tz='UTC')
    end = pd.Timestamp(date.fromisoformat(args.end)+timedelta(days=1), tz='UTC')
    expected = int((end.value-start.value)//3_600_000_000_000)
    if not 24 <= expected <= 366*24 or len(set(args.gold_run)) != len(args.gold_run):
        raise ValueError('invalid_combined_window_or_duplicate_run')
    frames, sources, reports, intervals = [], [], [], []
    for gold_id in args.gold_run:
        folder = ROOT/'data/gold'/str(gold_id)
        report = json.loads((folder/'report.json').read_text(encoding='utf-8'))
        path = folder/'station_hour_features.parquet'
        if hashlib.sha256(path.read_bytes()).hexdigest() != report['files'][0]['sha256']:
            raise ValueError('source_gold_checksum_mismatch')
        if report.get('source_gold_runs'):
            raise ValueError('combine_original_windows_only')
        part = pd.read_parquet(path)
        quality = json.loads((ROOT/'data/quality'/report['quality_run']/'report.json').read_text(encoding='utf-8'))
        lo, hi = pd.Timestamp(quality['start_utc']), pd.Timestamp(quality['end_utc'])+timedelta(hours=1)
        intervals.append((lo, hi))
        if part.observed_at.lt(lo).any() or part.observed_at.ge(hi).any():
            raise ValueError('source_gold_quality_window_mismatch')
        part['source_gold_run'] = str(gold_id)
        frames.append(part)
        reports.append(report)
        sources.extend(report['station_sources'])
    intervals.sort()
    if len({r['feature_definition'] for r in reports}) != 1 or len({r['boundary_batch_id'] for r in reports}) != 1:
        raise ValueError('source_gold_feature_definitions_differ')
    if intervals[0][0] != start or intervals[-1][1] != end or any(a[1] != b[0] for a,b in zip(intervals,intervals[1:])):
        raise ValueError('gold_windows_must_cover_full_range_without_overlap')
    frame = combine(frames, start, end)
    stations = []
    for sensor, group in frame.groupby('sensor_id', sort=True):
        source = next(s for s in sources if s['sensor_id'] == sensor)
        days = group.groupby(group.observed_at.dt.date).size()
        station = {k: source[k] for k in ['station_id','sensor_id','station_name','country_code','provider','licenses']}
        station.update(expected_hours=expected, pm25_hours=len(group), strict_quality_rows=len(group),
            missing_hours=expected-len(group), weather_matched_rows=len(group),
            exact_3h_target_rows=int(group.has_exact_3h_target.sum()),
            complete_model_rows=int(group.complete_model_row.sum()),
            strict_fraction=len(group)/expected, eligible_full_window=len(group)>=0.8*expected,
            days_with_gold=int(len(days)), days_with_fire_100km=int(group.loc[group.fire_detections_100km_24h.gt(0),'observed_at'].dt.date.nunique()))
        stations.append(station)
    eligible = {s['sensor_id'] for s in stations if s['eligible_full_window']}
    frame['station_eligible_full_window'] = frame.sensor_id.isin(eligible)
    run_id = str(uuid.uuid4())
    output = ROOT/'data/gold'/run_id
    output.mkdir(parents=True)
    path = output/'station_hour_features.parquet'
    frame.to_parquet(path, index=False)
    pd.testing.assert_frame_equal(frame,pd.read_parquet(path))
    body = path.read_bytes()
    report = {'run_id':run_id,'created_at':pd.Timestamp.now(tz='UTC').isoformat(),
        'status':'expanded_retrospective_development_dataset','training_ready':False,
        'start_utc':str(start),'end_utc':str(end-timedelta(hours=1)),
        'rows':len(frame),'stations':int(frame.station_id.nunique()),
        'rows_with_target':int(frame.has_exact_3h_target.sum()),
        'rows_with_history_and_target':int(frame.complete_model_row.sum()),
        'full_window_eligible_sensors':sorted(eligible),'station_sources':stations,
        'source_gold_runs':[{'run_id':r['run_id'],'sha256':r['files'][0]['sha256'],
                            'quality_run':r['quality_run'],'fire_batch_id':r['fire_batch_id']} for r in reports],
        'source_windows_utc':[[str(a),str(b)] for a,b in intervals],
        'feature_definition':reports[0]['feature_definition'],
        'feature_ranges':{c:{'min':float(frame[c].min()),'max':float(frame[c].max())} for c in frame if c.startswith('fire_detections_')},
        'files':[{'name':path.name,'sha256':hashlib.sha256(body).hexdigest()}],
        'warnings':['Development data; old October test has already been inspected, not a new independent test',
                    'Only station-months passing original 80% eligibility are included; gaps include excluded months',
                    'Station eligibility over the full 90-day window must also be checked before training',
                    'ERA5 and FIRMS historical availability at forecast time remains unverified',
                    'AirGradient sensors are not calibrated by this project; not representative of Southeast Asia']}
    s3 = client()
    for name, content in [(path.name,body),('report.json',json.dumps(report,ensure_ascii=False,indent=2).encode())]:
        key=f'station_hour/run_id={run_id}/{name}'
        s3.put_object(Bucket='gold',Key=key,Body=content)
        if s3.get_object(Bucket='gold',Key=key)['Body'].read()!=content:
            raise ValueError('expanded_gold_s3_mismatch')
        if name=='report.json': (output/name).write_bytes(content)
    table=pd.DataFrame(stations).drop(columns=['provider','licenses']).to_html(index=False)
    page=f'''<!doctype html><html lang="vi"><meta charset="utf-8"><title>Lịch sử mở rộng PM2.5</title>
<style>body{{font:16px system-ui;max-width:1400px;margin:35px auto;padding:20px}}table{{border-collapse:collapse;font-size:13px}}td,th{{padding:7px;border:1px solid #ccc}}.table{{overflow:auto}}</style>
<h1>Dữ liệu lịch sử {html.escape(args.start)} – {html.escape(args.end)}</h1>
<p>{len(frame):,} dòng trạm-giờ; {int(frame.complete_model_row.sum()):,} dòng đủ đặc trưng và nhãn trước 3 giờ.
Mỗi trạm được đối chiếu trên {expected:,} giờ, kể cả tháng bị loại do thiếu dữ liệu.</p>
<div class="table">{table}</div><p>Ghép lại nhãn t+3 giờ và đặc trưng quá khứ qua biên các đợt; không nội suy giờ thiếu.
Ngưỡng 80% là quy tắc của lô thử, không chứng minh cảm biến đã hiệu chuẩn.</p>
<p>Đây là tập phát triển hồi cứu. Kết quả test tháng 10 cũ đã được xem; bổ sung lịch sử không biến nó thành tập test độc lập mới.
Chưa huấn luyện hay thay mô hình đang lưu trong MLflow.</p></html>'''
    (output/'report.html').write_text(page,encoding='utf-8')
    print(json.dumps({'run_id':run_id,'rows':len(frame),'complete_rows':int(frame.complete_model_row.sum()),
                      'stations':stations,'report':str(output/'report.html')},ensure_ascii=True,indent=2))


if __name__=='__main__':
    try:
        main()
    except Exception as error:
        print('FAIL combined history:',type(error).__name__, str(error) if isinstance(error,ValueError) else '')
        raise SystemExit(1)
