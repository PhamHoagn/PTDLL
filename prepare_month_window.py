"""Build explicit full-month alignment without shrinking it to the shortest station."""
import hashlib
import argparse
import html
import json
import uuid
from datetime import date, timedelta

import geopandas as gpd
import pandas as pd
from shapely.geometry import Point

from ingest import ROOT
from prepare_common_window import WEATHER_FIELDS, exact_target, quality_mask
from storage_admin import client


def align_month(air, weather, sensors, start, end):
    air = air.loc[air.sensor_id.isin(sensors) & (air.observed_at >= start) & (air.observed_at < end)].copy()
    air['quality_eligible'] = quality_mask(air)
    w = weather.loc[weather.weather_kind.eq('reanalysis') & weather.weather_model.eq('era5') & ~weather.is_synthetic,
                    ['station_id', 'observed_at', *WEATHER_FIELDS, 'source_batch_id', 'weather_kind', 'weather_model']]
    w = w.rename(columns={'source_batch_id': 'weather_batch_id'})
    aligned = air.merge(w, on=['station_id', 'observed_at'], how='left', validate='many_to_one')
    aligned['weather_matched'] = aligned[WEATHER_FIELDS].notna().all(axis=1)
    strict = exact_target(aligned.loc[aligned.quality_eligible & aligned.weather_matched].copy())
    strict['eligible_for_fire_ml'] = False
    return aligned, strict


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--history-run', type=uuid.UUID)
    args = parser.parse_args()
    history_path = (ROOT / 'data/history' / str(args.history_run) / 'report.json') if args.history_run else max((ROOT / 'data/history').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    history = json.loads(history_path.read_text(encoding='utf-8'))
    source_report = max((ROOT / 'data/silver').glob('*/quality_report.json'), key=lambda p: p.stat().st_mtime)
    silver_report = json.loads(source_report.read_text(encoding='utf-8'))
    countries = gpd.read_parquet(max((ROOT / 'data/boundaries').glob('*/sea_countries.parquet'), key=lambda p: p.stat().st_mtime))
    geographic_audit, chosen = [], []
    for item in history['sensors']:
        shape = countries.loc[countries.country_code.eq(item['country_code'])].geometry.iloc[0]
        valid = bool(shape.covers(Point(item['longitude'], item['latitude'])))
        geographic_audit.append({'station_id': item['station_id'], 'country_code': item['country_code'], 'country_geometry_matches': valid})
        if valid and item['eligible_for_expanded_pilot'] and item['batch_id'] in silver_report['bronze_batches']:
            chosen.append(item)
    if not chosen:
        raise ValueError('no_verified_monthly_candidates')
    start = pd.Timestamp(date.fromisoformat(history['start_date']), tz='UTC')
    end = pd.Timestamp(date.fromisoformat(history['end_date']) + timedelta(days=1), tz='UTC')
    air = pd.read_parquet(source_report.parent / 'air_quality.parquet')
    weather = pd.read_parquet(source_report.parent / 'weather.parquet')
    aligned, strict = align_month(air, weather, [item['sensor_id'] for item in chosen], start, end)
    expected = int((end.value-start.value) // 3_600_000_000_000)
    summary = []
    for item in chosen:
        group = aligned.loc[aligned.sensor_id.eq(item['sensor_id'])]
        good = strict.loc[strict.sensor_id.eq(item['sensor_id'])]
        summary.append({'station_id': item['station_id'], 'sensor_id': item['sensor_id'],
                        'station_name': item['station_name'], 'country_code': item['country_code'],
                        'provider': item['provider'], 'licenses': item['licenses'], 'expected_hours': expected,
                        'pm25_hours': int(group.observed_at.nunique()), 'missing_hours': expected-int(group.observed_at.nunique()),
                        'weather_matched_rows': int(group.weather_matched.sum()), 'strict_quality_rows': len(good),
                        'exact_3h_target_rows': int(good.target_pm25_3h.notna().sum())})
    run_id = str(uuid.uuid4())
    output = ROOT / 'data/quality' / run_id
    output.mkdir(parents=True)
    report = {'run_id': run_id, 'history_run': history['run_id'], 'silver_run': source_report.parent.name,
              'start_utc': str(start), 'end_utc': str(pd.Timestamp(end.value-3_600_000_000_000, tz='UTC')),
              'window_policy': 'explicit full month, independent missing-hour counts per sensor',
              'sensors': summary, 'geographic_audit': geographic_audit,
              'aligned_rows': len(aligned), 'strict_quality_rows': len(strict),
              'exact_3h_target_rows': int(strict.target_pm25_3h.notna().sum()), 'gold_ready': False,
              'blocking_reason': 'Alignment only: run build_gold to verify historical fire coverage',
              'training_ready': False, 'files': []}
    s3 = client()
    for name, frame in [('pm25_era5_alignment', aligned), ('strict_quality_candidates', strict)]:
        path = output / f'{name}.parquet'
        frame.to_parquet(path, index=False)
        pd.testing.assert_frame_equal(frame, pd.read_parquet(path))
        body = path.read_bytes()
        key = f'quality/{run_id}/{path.name}'
        s3.put_object(Bucket='silver', Key=key, Body=body)
        if s3.get_object(Bucket='silver', Key=key)['Body'].read() != body:
            raise ValueError('month_alignment_s3_mismatch')
        report['files'].append({'name': path.name, 'sha256': hashlib.sha256(body).hexdigest()})
    body = json.dumps(report, ensure_ascii=False, indent=2).encode('utf-8')
    (output / 'report.json').write_bytes(body)
    s3.put_object(Bucket='silver', Key=f'quality/{run_id}/report.json', Body=body)
    table = pd.DataFrame(summary).drop(columns=['provider', 'licenses']).to_html(index=False)
    page = f'''<!doctype html><html lang="vi"><meta charset="utf-8"><title>Dữ liệu lịch sử 30 ngày</title>
<style>body{{font:16px system-ui;max-width:1200px;margin:40px auto;padding:20px}}table{{border-collapse:collapse}}td,th{{padding:8px;border:1px solid #ccc}}</style>
<h1>Dữ liệu PM2.5–ERA5: {html.escape(history['start_date'])} đến {html.escape(history['end_date'])}</h1>
{table}<p>Tổng {len(strict)} dòng đạt tiêu chí; {report['exact_3h_target_rows']} target đúng t+3 giờ.</p>
<p>Mỗi trạm được đánh giá trên toàn bộ {expected} giờ. Không thu hẹp cửa sổ để che giờ thiếu, không nội suy PM2.5.
ERA5 là tái phân tích hồi cứu. Hai trạm Việt Nam từ AirGradient; chất lượng metadata và độ đầy đủ không chứng minh độ chính xác đã được hiệu chuẩn.</p>
<p>Lựa chọn trạm là mẫu có giới hạn, không đại diện toàn Đông Nam Á. Trạm có tọa độ không khớp quốc gia bị loại khỏi lựa chọn.</p></html>'''
    (output / 'report.html').write_text(page, encoding='utf-8')
    print(f'MONTH_ALIGNMENT rows={len(strict)} target_rows={report["exact_3h_target_rows"]} stations={len(summary)}', flush=True)
    print(f'REPORT {output / "report.html"}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL month alignment: {type(error).__name__}', flush=True)
        raise SystemExit(1)
