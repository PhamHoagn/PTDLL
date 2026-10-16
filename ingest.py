"""Small reproducible Bronze batch for FIRMS, OpenAQ and Open-Meteo."""
import argparse
import csv
import hashlib
import io
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import requests
from dotenv import dotenv_values

from storage_admin import client as s3_client

ROOT = Path(__file__).resolve().parent
SEA_COUNTRIES = {'VN', 'TH', 'ID', 'MY', 'SG', 'PH', 'KH', 'LA', 'MM', 'BN', 'TL'}


def utc_now():
    return datetime.now(timezone.utc)


def iso(value):
    return value.isoformat().replace('+00:00', 'Z')


def csv_count(body):
    reader = csv.DictReader(io.StringIO(body.decode('utf-8-sig')))
    required = {'latitude', 'longitude', 'acq_date', 'acq_time'}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError('Unexpected FIRMS schema')
    return sum(1 for _ in reader)


def select_locations(locations, limit):
    candidates = []
    for location in locations:
        if location.get('country', {}).get('code') not in SEA_COUNTRIES:
            continue
        coords = location.get('coordinates') or {}
        if coords.get('latitude') is None or coords.get('longitude') is None:
            continue
        if not any(sensor.get('parameter', {}).get('id') == 2 for sensor in location.get('sensors', [])):
            continue
        candidates.append(location)
    candidates.sort(key=lambda item: (item.get('datetimeLast') or {}).get('utc', ''), reverse=True)
    return candidates[:limit]


class Batch:
    def __init__(self, source, conn, s3, options):
        self.source, self.conn, self.s3 = source, conn, s3
        self.batch_id = str(uuid.uuid4())
        now = utc_now()
        self.prefix = f'{source}/year={now:%Y}/month={now:%m}/day={now:%d}/{self.batch_id}'
        self.directory = ROOT / 'data' / 'bronze' / self.prefix
        self.directory.mkdir(parents=True, exist_ok=False)
        self.manifest = {'batch_id': self.batch_id, 'source': source, 'started_at': iso(now),
                         'is_synthetic': False, 'options': options, 'files': [], 'errors': []}
        with conn.cursor() as cursor:
            cursor.execute("INSERT INTO ingestion_batch(batch_id,source,status,is_synthetic) VALUES (%s,%s,'running',false)",
                           (self.batch_id, source))

    def store(self, filename, body, records, content_type, endpoint, params):
        # The endpoint is a safe template, never a prepared request URL containing API keys.
        destination = self.directory / filename
        with destination.open('xb') as handle:
            handle.write(body)
        digest = hashlib.sha256(body).hexdigest()
        key = f'{self.prefix}/{filename}'
        self.s3.put_object(Bucket='bronze', Key=key, Body=body, ContentType=content_type,
                           Metadata={'sha256': digest, 'batch_id': self.batch_id})
        actual = self.s3.get_object(Bucket='bronze', Key=key)['Body'].read()
        if hashlib.sha256(actual).hexdigest() != digest:
            raise ValueError('Object checksum mismatch')
        self.manifest['files'].append({'name': filename, 's3_key': key, 'bytes': len(body),
                                       'records': records, 'sha256': digest, 'endpoint': endpoint,
                                       'params': params, 'ingested_at': iso(utc_now())})

    def error(self, label, error):
        # URLs and response bodies may contain secrets. Record safe diagnostics only.
        status = error.response.status_code if isinstance(error, requests.HTTPError) else None
        self.manifest['errors'].append({'task': label, 'type': type(error).__name__, 'http_status': status})
        print(f'WARNING {self.source}/{label}: {type(error).__name__}, HTTP={status}', flush=True)

    def finish(self):
        errors = len(self.manifest['errors'])
        status = 'succeeded' if not errors else ('partial' if self.manifest['files'] else 'failed')
        self.manifest.update(status=status, finished_at=iso(utc_now()))
        body = json.dumps(self.manifest, ensure_ascii=False, indent=2).encode('utf-8')
        (self.directory / 'manifest.json').write_bytes(body)
        try:
            self.s3.put_object(Bucket='bronze', Key=f'{self.prefix}/manifest.json', Body=body,
                               ContentType='application/json')
        except Exception as error:
            status = 'partial' if self.manifest['files'] else 'failed'
            errors += 1
            self.error('manifest-upload', error)
            self.manifest['status'] = status
            (self.directory / 'manifest.json').write_text(json.dumps(self.manifest, indent=2), encoding='utf-8')
        count = sum(item['records'] for item in self.manifest['files'])
        with self.conn.cursor() as cursor:
            cursor.execute("UPDATE ingestion_batch SET status=%s,finished_at=now(),record_count=%s,error_count=%s,source_uri=%s WHERE batch_id=%s",
                           (status, count, errors, f's3://bronze/{self.prefix}', self.batch_id))
        print(f'{self.source}: {status}, records={count}, files={len(self.manifest["files"])} batch={self.batch_id}', flush=True)
        return status


def fetch(url, params=None, headers=None):
    for attempt in range(3):
        try:
            response = requests.get(url, params=params, headers=headers, timeout=(10, 45))
            if response.status_code == 429 or response.status_code >= 500:
                if attempt < 2:
                    time.sleep(min(10, max(2, int(response.headers.get('Retry-After', '2')))))
                    continue
            response.raise_for_status()
            return response
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError('Request failed')


def firms(batch, env, bbox):
    for sensor in ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT'):
        try:
            url = f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{env["FIRMS_MAP_KEY"]}/{sensor}/{bbox}/1'
            response = fetch(url)
            batch.store(sensor + '.csv', response.content, csv_count(response.content), 'text/csv',
                        'https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[BBOX]/1',
                        {'sensor': sensor, 'bbox': bbox, 'days': 1})
        except Exception as error:
            batch.error(sensor, error)


def openaq(batch, env, bbox, limit, days, max_pages):
    headers = {'X-API-Key': env['OPENAQ_API_KEY']}
    locations = []
    for page in range(1, max_pages + 1):
        params = {'bbox': bbox, 'parameters_id': 2, 'limit': 100, 'page': page}
        response = fetch('https://api.openaq.org/v3/locations', params, headers)
        results = response.json()['results']
        batch.store(f'locations-page-{page}.json', response.content, len(results), 'application/json',
                    'https://api.openaq.org/v3/locations', params)
        locations.extend(results)
        if len(results) < 100:
            break
        time.sleep(0.3)
    selected = select_locations(locations, limit)
    now = utc_now()
    for location in selected:
        for sensor in location['sensors']:
            if sensor.get('parameter', {}).get('id') != 2:
                continue
            try:
                for page in range(1, max_pages + 1):
                    params = {'datetime_from': iso(now - timedelta(days=days)), 'datetime_to': iso(now),
                              'limit': 1000, 'page': page}
                    endpoint = f'https://api.openaq.org/v3/sensors/{sensor["id"]}/hours'
                    response = fetch(endpoint, params, headers)
                    results = response.json()['results']
                    batch.store(f'sensor-{sensor["id"]}-hours-page-{page}.json', response.content,
                                len(results), 'application/json', endpoint, params)
                    if not results:
                        print(f'NOTE OpenAQ sensor={sensor["id"]}: no hourly values in requested interval', flush=True)
                    if len(results) < 1000:
                        break
                    time.sleep(0.3)
                else:
                    raise ValueError('Measurement pagination cap reached; narrow time range')
            except Exception as error:
                batch.error(f'sensor-{sensor["id"]}', error)
    batch.manifest['selected_location_ids'] = [item['id'] for item in selected]
    batch.manifest['location_discovery_page_cap'] = max_pages
    return selected


def weather(batch, locations):
    targets = [(str(item['id']), item['coordinates']['latitude'], item['coordinates']['longitude'])
               for item in locations]
    if not targets:
        targets = [('bangkok-fallback', 13.7563, 100.5018)]
    for name, latitude, longitude in targets:
        try:
            params = {'latitude': latitude, 'longitude': longitude, 'timezone': 'UTC',
                      'past_days': 1, 'forecast_days': 1, 'wind_speed_unit': 'ms',
                      'hourly': 'temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m'}
            endpoint = 'https://api.open-meteo.com/v1/forecast'
            response = fetch(endpoint, params)
            records = len(response.json()['hourly']['time'])
            batch.store(f'location-{name}.json', response.content, records, 'application/json', endpoint, params)
        except Exception as error:
            batch.error(name, error)
    batch.manifest['weather_kind'] = 'weather model output; includes forecasts, not station observations'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--bbox', default='95,-11,141,29', help='west,south,east,north; coarse SEA rectangle')
    parser.add_argument('--stations', type=int, default=3)
    parser.add_argument('--days', type=int, default=7, help='OpenAQ lookback days')
    parser.add_argument('--max-pages', type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.stations <= 20 or not 1 <= args.days <= 30 or not 1 <= args.max_pages <= 10:
        parser.error('stations: 1..20, days: 1..30, max-pages: 1..10')
    bounds = [float(value) for value in args.bbox.split(',')]
    if len(bounds) != 4 or not (-180 <= bounds[0] < bounds[2] <= 180 and -90 <= bounds[1] < bounds[3] <= 90):
        parser.error('Invalid bounding box')
    env = dotenv_values(ROOT / '.env')
    for key in ('FIRMS_MAP_KEY', 'OPENAQ_API_KEY'):
        if not env.get(key):
            parser.error(f'Missing {key}')
    options = vars(args)
    statuses, locations = [], []
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], connect_timeout=10, autocommit=True) as conn:
        s3 = s3_client()
        s3.head_bucket(Bucket='bronze')
        for source in ('NASA_FIRMS', 'OpenAQ', 'OpenMeteo'):
            batch = Batch(source, conn, s3, options)
            try:
                if source == 'NASA_FIRMS':
                    firms(batch, env, args.bbox)
                elif source == 'OpenAQ':
                    locations = openaq(batch, env, args.bbox, args.stations, args.days, args.max_pages)
                else:
                    weather(batch, locations)
            except Exception as error:
                batch.error('source', error)
            statuses.append(batch.finish())
    return 0 if all(status == 'succeeded' for status in statuses) else 1


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f'FAIL ingestion: {type(error).__name__}', flush=True)
        raise SystemExit(1)
