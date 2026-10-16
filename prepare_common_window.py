"""Build audited PM2.5/ERA5 alignment; not yet a fire-feature Gold dataset."""
import hashlib
import html
import json
import uuid
from pathlib import Path

import pandas as pd

from storage_admin import client

ROOT = Path(__file__).resolve().parent
WEATHER_FIELDS = ['temperature_c', 'humidity_pct', 'precipitation_mm', 'wind_speed_ms', 'wind_direction_deg']


def quality_mask(air):
    return (~air.has_flags & ~air.is_synthetic & air.coverage_pct.between(0, 100)
            & air.complete_pct.between(75, 100)
            & air.expected_interval.eq('01:00:00') & air.observed_interval.eq('01:00:00'))


def exact_target(frame):
    frame = frame.copy()
    future = frame[['sensor_id', 'observed_at', 'pm25_ugm3']].rename(columns={'pm25_ugm3': 'target_pm25_3h'})
    future['observed_at'] = future['observed_at'].map(lambda stamp: pd.Timestamp(stamp.value - 10_800_000_000_000, tz='UTC'))
    return frame.merge(future, on=['sensor_id', 'observed_at'], how='left', validate='one_to_one')


def main():
    source_report = max((ROOT / 'data' / 'silver').glob('*/quality_report.json'), key=lambda p: p.stat().st_mtime)
    air = pd.read_parquet(source_report.parent / 'air_quality.parquet')
    weather = pd.read_parquet(source_report.parent / 'weather.parquet')
    weather = weather.loc[weather.weather_kind.eq('reanalysis') & weather.weather_model.eq('era5') & ~weather.is_synthetic].copy()
    if weather.empty or air.empty:
        raise ValueError('no_historical_overlap')
    stations = sorted(set(air.station_id) & set(weather.station_id))
    if not stations:
        raise ValueError('no_common_stations')
    air = air.loc[air.station_id.isin(stations)].copy()
    start = max(air.groupby('station_id').observed_at.min().max(),
                weather.groupby('station_id').observed_at.min().max())
    end = min(air.groupby('station_id').observed_at.max().min(),
              weather.groupby('station_id').observed_at.max().min())
    if start > end:
        raise ValueError('no_common_time_window')
    air = air.loc[air.observed_at.between(start, end)].copy()
    air['quality_eligible'] = quality_mask(air)
    w = weather[['station_id', 'observed_at', *WEATHER_FIELDS, 'source_batch_id', 'weather_kind', 'weather_model']].rename(columns={'source_batch_id': 'weather_batch_id'})
    aligned = air.merge(w, on=['station_id', 'observed_at'], how='left', validate='many_to_one', indicator=True)
    aligned['weather_matched'] = aligned['_merge'].eq('both') & aligned[WEATHER_FIELDS].notna().all(axis=1)
    aligned = aligned.drop(columns='_merge')
    strict = aligned.loc[aligned.quality_eligible & aligned.weather_matched].copy()
    candidates = exact_target(strict)
    candidates['eligible_for_fire_ml'] = False
    summary = []
    for (station, sensor), group in aligned.groupby(['station_id', 'sensor_id']):
        expected = int((end.value - start.value) // 3_600_000_000_000) + 1
        missing = expected - group.observed_at.nunique()
        good = group.loc[group.quality_eligible & group.weather_matched]
        summary.append({'station_id': station, 'sensor_id': sensor, 'expected_hours': expected,
                        'pm25_hours': int(group.observed_at.nunique()), 'missing_hours': int(missing),
                        'weather_matched_rows': int(group.weather_matched.sum()),
                        'strict_quality_rows': len(good),
                        'coverage_warning_rows': int((~group.coverage_pct.between(0, 100)).sum())})
    run_id = str(uuid.uuid4())
    output = ROOT / 'data' / 'quality' / run_id
    output.mkdir(parents=True)
    report = {'run_id': run_id, 'silver_run': source_report.parent.name,
              'start_utc': str(start), 'end_utc': str(end), 'sensors': summary,
              'aligned_rows': len(aligned), 'strict_quality_rows': len(strict),
              'exact_3h_target_rows': int(candidates.target_pm25_3h.notna().sum()),
              'gold_ready': False, 'blocking_reason': 'No matching historical FIRMS/fire coverage; sample too short for model evaluation',
              'reanalysis_warning': 'ERA5 is retrospective; publication lag prevents treating it as real-time available features'}
    s3 = client()
    for name, frame in [('pm25_era5_alignment', aligned), ('strict_quality_candidates', candidates)]:
        path = output / f'{name}.parquet'
        frame.to_parquet(path, index=False)
        pd.testing.assert_frame_equal(frame, pd.read_parquet(path))
        body = path.read_bytes()
        key = f'quality/{run_id}/{name}.parquet'
        s3.put_object(Bucket='silver', Key=key, Body=body)
        assert hashlib.sha256(s3.get_object(Bucket='silver', Key=key)['Body'].read()).digest() == hashlib.sha256(body).digest()
    (output / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    s3.put_object(Bucket='silver', Key=f'quality/{run_id}/report.json', Body=json.dumps(report).encode())
    table = pd.DataFrame(summary).to_html(index=False)
    page = f'''<!doctype html><html lang="vi"><meta charset="utf-8"><title>Khoảng dữ liệu chung</title>
<style>body{{font:16px system-ui;margin:40px auto;max-width:1100px;padding:20px}}table{{border-collapse:collapse;width:100%}}th,td{{border:1px solid #ccc;padding:9px}}th{{background:#eef3f7}}</style>
<h1>Kiểm tra dữ liệu trước Gold</h1><p>Khoảng chung: {html.escape(str(start))} đến {html.escape(str(end))}.</p>
{table}<p>Ghép PM2.5 và ERA5: {len(aligned)} dòng. Đạt tiêu chí chất lượng nghiêm ngặt: {len(strict)} dòng.
Có target đúng t+3 giờ: {report['exact_3h_target_rows']} dòng.</p>
<p>Coverage 2400% và metadata khoảng đo 24 giờ đã có trong response gốc OpenAQ. Chưa đủ căn cứ để kết luận giá trị PM2.5 sai; giữ Silver, tạm loại khỏi tập có tiêu chí nghiêm ngặt.</p>
<p>ERA5 là tái phân tích khí tượng lịch sử, có độ trễ công bố. Chưa có điểm cháy và xác nhận độ phủ FIRMS cho cùng khoảng thời gian nên chưa tạo Gold hoặc coi fire_count=0.</p>
<p>Không nội suy PM2.5. Target được ghép theo timestamp chính xác, không dịch ba dòng qua các giờ bị thiếu. Dữ liệu hiện chỉ phục vụ kiểm thử ghép; chưa đủ train/test theo mùa.</p></html>'''
    (output / 'report.html').write_text(page, encoding='utf-8')
    print(json.dumps(report, indent=2))
    print(f'REPORT {output / "report.html"}')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL common window: {type(error).__name__}')
        raise SystemExit(1)
