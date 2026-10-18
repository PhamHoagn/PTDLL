"""Mở rộng lịch sử theo các trạm đã chọn; mỗi lần tối đa 31 ngày."""
import argparse
import hashlib
import json
import uuid
from datetime import date, datetime, timedelta, timezone

import geopandas as gpd
import pandas as pd
import psycopg
from dotenv import dotenv_values

from bounded_download import download
from collect_gold_sources import availability_rows
from expand_history import api, audit_hours, country_matches
from ingest import Batch, ROOT
from silver import transform
from storage_admin import client

SOURCE_HISTORY = '40093359-b264-4c5d-bc07-f9ef212bbc62'


def cached(endpoint, params):
    # Include endpoint: identical date parameters on different sensors are NOT interchangeable.
    matches = []
    for path in (ROOT / 'data/bronze/OpenAQ').rglob('manifest.json'):
        manifest = json.loads(path.read_text(encoding='utf-8'))
        if manifest['status'] not in ('succeeded', 'partial'):
            continue
        for item in manifest['files']:
            if item['endpoint'] == endpoint and item['params'] == params:
                matches.append((item['ingested_at'], path, item, manifest['batch_id']))
    if not matches:
        return None
    _, path, item, batch_id = max(matches, key=lambda x: x[0])
    body = (path.parent / item['name']).read_bytes()
    if hashlib.sha256(body).hexdigest() != item['sha256']:
        raise ValueError('cached_hours_checksum_mismatch')
    return body, batch_id, item['ingested_at']


def collect(start_date, end_date, source_history=SOURCE_HISTORY):
    start = pd.Timestamp(date.fromisoformat(start_date), tz='UTC')
    end = pd.Timestamp(date.fromisoformat(end_date) + timedelta(days=1), tz='UTC')
    if not 1 <= (end.value - start.value) // 86_400_000_000_000 <= 31:
        raise ValueError('backfill_window_must_be_1_to_31_days')
    source = json.loads((ROOT / 'data/history' / str(uuid.UUID(source_history)) / 'report.json').read_text(encoding='utf-8'))
    targets = [item for item in source['sensors'] if item['eligible_for_expanded_pilot']]
    if not targets or len(targets) > 9:
        raise ValueError('invalid_backfill_station_set')
    env, s3 = dotenv_values(ROOT / '.env'), client()
    boundaries = gpd.read_parquet(max((ROOT / 'data/boundaries').glob('*/sea_countries.parquet'), key=lambda p: p.stat().st_mtime))
    run_id = str(uuid.uuid4())
    folder = ROOT / 'data/history' / run_id
    folder.mkdir(parents=True)
    report = {'run_id': run_id, 'created_at': datetime.now(timezone.utc).isoformat(),
              'start_date': start_date, 'end_date': end_date, 'source_history': source_history,
              'selection_policy': 'Fixed eligible stations from earlier pilot; not representative sampling',
              'sensors': [], 'failed_sensors': [], 'training_ready': False}
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'],
                         autocommit=True, connect_timeout=10) as conn:
        survey = Batch('HistorySurvey', conn, s3, {'purpose': 'backfill', 'history_run': run_id})
        try:
            body = download('https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/' + env['FIRMS_MAP_KEY'] + '/all')
            survey.store('availability.txt', body, 0, 'text/plain',
                         'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all', {})
            available = availability_rows(body)
            report['firms_available'] = all(available[p]['min_date'] <= str((start-timedelta(days=1)).date())
                and available[p]['max_date'] >= end_date for p in ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT'))
            if not report['firms_available']:
                raise ValueError('backfill_fire_dates_unavailable')
            for target in targets:
                location_id, sensor_id = int(target['station_id'].split(':')[1]), int(target['sensor_id'])
                batch = Batch('OpenAQ', conn, s3, {'purpose': 'history_backfill', 'history_run': run_id,
                    'start_date': start_date, 'end_date': end_date, 'location_id': location_id, 'sensor_id': sensor_id})
                try:
                    endpoint = f'https://api.openaq.org/v3/locations/{location_id}'
                    body = api(endpoint, {}, env['OPENAQ_API_KEY'])
                    location = json.loads(body)['results'][0]
                    batch.store('locations-page-selected.json', body, 1, 'application/json', endpoint, {})
                    shape = boundaries.loc[boundaries.country_code.eq(target['country_code'])].geometry.iloc[0]
                    if (not country_matches(location, shape) or location.get('isMobile') or
                        not any(s['id'] == sensor_id and s['parameter']['id'] == 2 for s in location['sensors'])):
                        raise ValueError('backfill_station_metadata_changed')
                    for page in range(1, 3):
                        endpoint = f'https://api.openaq.org/v3/sensors/{sensor_id}/hours'
                        params = {'datetime_from': start.isoformat(), 'datetime_to': end.isoformat(), 'limit': 1000, 'page': page}
                        prior = cached(endpoint, params)
                        body = prior[0] if prior else api(endpoint, params, env['OPENAQ_API_KEY'])
                        rows = json.loads(body)['results']
                        batch.store(f'sensor-{sensor_id}-hours-page-{page}.json', body, len(rows), 'application/json', endpoint, params)
                        if prior:
                            batch.manifest['files'][-1].update(reused_from_batch_id=prior[1], original_ingested_at=prior[2])
                        if len(rows) < 1000:
                            break
                    else:
                        raise ValueError('backfill_pagination_cap')
                    payloads = [(batch.manifest, item, (batch.directory/item['name']).read_bytes()) for item in batch.manifest['files']]
                    frames, rejects, _ = transform(payloads)
                    metrics = audit_hours(frames['air_quality'], start, end)
                    metrics.update(station_id=target['station_id'], sensor_id=str(sensor_id), country_code=target['country_code'],
                        station_name=location['name'], latitude=location['coordinates']['latitude'],
                        longitude=location['coordinates']['longitude'], batch_id=batch.batch_id, rejected_rows=len(rejects),
                        provider=location.get('provider'), licenses=location.get('licenses'))
                    report['sensors'].append(metrics)
                    print(f'BACKFILL {start_date} {target["station_id"]}: strict={metrics["strict_hours"]}/{metrics["expected_hours"]}', flush=True)
                except Exception as error:
                    batch.error('backfill', error)
                    report['failed_sensors'].append({'sensor_id': sensor_id, 'error': type(error).__name__})
                if batch.finish() != 'succeeded' and not any(x['sensor_id'] == sensor_id for x in report['failed_sensors']):
                    report['failed_sensors'].append({'sensor_id': sensor_id, 'error': 'batch_not_succeeded'})
        except Exception as error:
            survey.error('backfill_survey', error)
        report['survey_status'] = survey.finish()
    report['selected_for_weather'] = [x['station_id'] for x in report['sensors'] if x['eligible_for_expanded_pilot']]
    body = json.dumps(report, ensure_ascii=False, indent=2).encode()
    (folder/'report.json').write_bytes(body)
    s3.put_object(Bucket='silver', Key=f'history/{run_id}/report.json', Body=body)
    if s3.get_object(Bucket='silver', Key=f'history/{run_id}/report.json')['Body'].read() != body:
        raise ValueError('backfill_report_s3_mismatch')
    print('HISTORY_RUN', run_id, flush=True)
    if report['survey_status'] != 'succeeded' or report['failed_sensors']:
        raise ValueError('backfill_incomplete_see_report')
    return run_id


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    parser.add_argument('--source-history', default=SOURCE_HISTORY)
    args = parser.parse_args()
    try:
        collect(args.start, args.end, args.source_history)
    except Exception as error:
        print('FAIL backfill:', type(error).__name__, flush=True)
        raise SystemExit(1)
