"""Collect ERA5 and FIRMS for quality-selected stations over an explicit audited month."""
import csv
import argparse
import hashlib
import io
import json
import math
from datetime import date, timedelta
from urllib.parse import urlencode
from uuid import UUID

import psycopg
from dotenv import dotenv_values

from bounded_download import download
from collect_gold_sources import availability_rows
from ingest import Batch, ROOT, csv_count
from storage_admin import client

PRODUCTS = ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT')


def chunks(start, end, size=5):
    while start <= end:
        count = min(size, (end-start).days+1)
        yield start, count
        start += timedelta(days=count)


def cache(source, params, suffix):
    for path in sorted((ROOT / 'data/bronze' / source).rglob('manifest.json'), reverse=True):
        manifest = json.loads(path.read_text(encoding='utf-8'))
        if manifest['status'] not in ('partial', 'succeeded'):
            continue
        for item in manifest['files']:
            if item['params'] == params and item['name'].endswith(suffix):
                body = (path.parent / item['name']).read_bytes()
                if hashlib.sha256(body).hexdigest() != item['sha256']:
                    raise ValueError('cached_context_checksum_mismatch')
                return body, manifest['batch_id'], item['ingested_at']
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--history-run', type=UUID)
    args = parser.parse_args()
    report_path = (ROOT / 'data/history' / str(args.history_run) / 'report.json') if args.history_run else max((ROOT / 'data/history').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    report = json.loads(report_path.read_text(encoding='utf-8'))
    targets = [item for item in report['sensors'] if item['eligible_for_expanded_pilot']]
    if not targets or len(targets) > 9 or report['survey_status'] != 'succeeded':
        raise ValueError('history_selection_not_ready')
    start, end = date.fromisoformat(report['start_date']), date.fromisoformat(report['end_date'])
    if not 1 <= (end-start).days+1 <= 31:
        raise ValueError('context_window_exceeds_limit')
    fire_start = start - timedelta(days=1)
    bbox = ','.join(map(str, [math.floor(min(x['longitude'] for x in targets)-2),
                             math.floor(min(x['latitude'] for x in targets)-2),
                             math.ceil(max(x['longitude'] for x in targets)+2),
                             math.ceil(max(x['latitude'] for x in targets)+2)]))
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'), user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'], autocommit=True, connect_timeout=10) as conn:
        for item in targets:
            batch = Batch('OpenMeteoArchive', conn, s3, {'purpose': 'monthly_context', 'history_run': report['run_id'],
                         'start_date': str(start), 'end_date': str(end), 'station_id': item['station_id']})
            try:
                params = {'latitude': item['latitude'], 'longitude': item['longitude'], 'start_date': str(start),
                          'end_date': str(end), 'models': 'era5', 'timezone': 'UTC', 'wind_speed_unit': 'ms',
                          'hourly': 'temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m'}
                endpoint = 'https://archive-api.open-meteo.com/v1/archive'
                prior = cache('OpenMeteoArchive', params, '.json')
                body = prior[0] if prior else download(endpoint + '?' + urlencode(params))
                count = len(json.loads(body)['hourly']['time'])
                batch.store(f'location-{item["station_id"].split(":")[-1]}.json', body, count, 'application/json', endpoint, params)
                if prior:
                    batch.manifest['files'][-1].update(reused_from_batch_id=prior[1], original_ingested_at=prior[2])
                print(f'ERA5 {item["station_id"]}: {count} hours', flush=True)
            except Exception as error:
                batch.error('weather', error)
            if batch.finish() != 'succeeded':
                raise ValueError('monthly_weather_incomplete')
        batch = Batch('NASA_FIRMS', conn, s3, {'purpose': 'historical_gold', 'history_run': report['run_id'],
                      'start_date': str(fire_start), 'end_date': str(end), 'bbox': bbox, 'sensors': list(PRODUCTS)})
        coverage = []
        try:
            body = download(f'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{env["FIRMS_MAP_KEY"]}/all')
            available = availability_rows(body)
            batch.store('availability.txt', body, 0, 'text/plain',
                        'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all', {})
            for product in PRODUCTS:
                if not available[product]['min_date'] <= str(fire_start) <= str(end) <= available[product]['max_date']:
                    raise ValueError('firms_month_unavailable')
                for day, count in chunks(fire_start, end):
                    params = {'sensor': product, 'bbox': bbox, 'days': count, 'start_date': str(day)}
                    prior = cache('NASA_FIRMS', params, '.csv')
                    body = prior[0] if prior else download(f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{env["FIRMS_MAP_KEY"]}/{product}/{bbox}/{count}/{day}')
                    csv_count(body)
                    rows = list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
                    dates = {str(day + timedelta(days=i)) for i in range(count)}
                    west, south, east, north = map(float, bbox.split(','))
                    if any(r['acq_date'] not in dates or not (west <= float(r['longitude']) <= east and south <= float(r['latitude']) <= north) for r in rows):
                        raise ValueError('firms_month_date_or_bbox_mismatch')
                    name = f'{product}-{day}-{count}days.csv'
                    batch.store(name, body, len(rows), 'text/csv',
                                'https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[BBOX]/[DAYS]/[DATE]', params)
                    if prior:
                        batch.manifest['files'][-1].update(reused_from_batch_id=prior[1], original_ingested_at=prior[2])
                    for date_string in sorted(dates):
                        coverage.append({'sensor': product, 'date': date_string, 'file': name,
                                         'records': sum(r['acq_date'] == date_string for r in rows)})
                    print(f'FIRMS {product} {day} +{count} days: {len(rows)} detections', flush=True)
        except Exception as error:
            batch.error('monthly_fire', error)
        batch.manifest['requested_product_days'] = coverage
        if batch.finish() != 'succeeded':
            raise ValueError('monthly_fire_incomplete')
    print(f'CONTEXT_READY history={report["run_id"]} bbox={bbox}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL monthly context: {type(error).__name__}', flush=True)
        raise SystemExit(1)
