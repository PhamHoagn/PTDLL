"""Collect bounded historical FIRMS and Natural Earth boundaries into Bronze."""
import csv
import io
import json
import hashlib
from datetime import timedelta

import geopandas as gpd
import pandas as pd
import psycopg
from dotenv import dotenv_values

from ingest import Batch, ROOT, SEA_COUNTRIES, csv_count, fetch
from storage_admin import client
from bounded_download import download

SENSORS = ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT')
BBOX = '90,-12,142,29'
BOUNDARY_URL = 'https://naciscdn.org/naturalearth/10m/cultural/ne_10m_admin_0_countries.zip'


def availability_rows(body):
    rows = list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
    if not rows or not {'data_id', 'min_date', 'max_date'} <= set(rows[0]):
        raise ValueError('invalid_availability_schema')
    return {row['data_id']: row for row in rows}


def verified_cached_response(params):
    """Reuse immutable successful files from an interrupted matching historical request."""
    for path in sorted((ROOT / 'data/bronze/NASA_FIRMS').rglob('manifest.json'), reverse=True):
        prior = json.loads(path.read_text(encoding='utf-8'))
        if prior['status'] not in ('partial', 'succeeded') or prior['options'].get('purpose') != 'historical_gold':
            continue
        for item in prior['files']:
            if item['params'] == params:
                body = (path.parent / item['name']).read_bytes()
                if hashlib.sha256(body).hexdigest() != item['sha256']:
                    raise ValueError('cached_bronze_checksum_mismatch')
                return body, prior['batch_id'], item['ingested_at']
    return None


def main():
    report_path = max((ROOT / 'data/quality').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    report = json.loads(report_path.read_text(encoding='utf-8'))
    start = (pd.Timestamp(report['start_utc']).to_pydatetime() - timedelta(hours=24)).date()
    end = pd.Timestamp(report['end_utc']).date()
    if (end - start).days > 30:
        raise ValueError('historical_window_exceeds_31_days')
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], autocommit=True, connect_timeout=10) as conn:
        batch = Batch('NASA_FIRMS', conn, s3, {'start_date': str(start), 'end_date': str(end),
                                             'bbox': BBOX, 'purpose': 'historical_gold', 'sensors': list(SENSORS)})
        coverage = []
        try:
            body = download(f'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{env["FIRMS_MAP_KEY"]}/all')
            available = availability_rows(body)
            # Silver only parses CSV hotspot files; this evidence is stored as text.
            batch.store('availability.txt', body, 0, 'text/plain',
                        'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all', {})
            for sensor in SENSORS:
                bounds = available.get(sensor, {})
                if not bounds or str(start) < bounds['min_date'] or str(end) > bounds['max_date']:
                    raise ValueError('requested_dates_not_available')
                day = start
                while day <= end:
                    params = {'sensor': sensor, 'bbox': BBOX, 'days': 1, 'start_date': str(day)}
                    cached = verified_cached_response(params)
                    content = cached[0] if cached else download(f'https://firms.modaps.eosdis.nasa.gov/api/area/csv/{env["FIRMS_MAP_KEY"]}/{sensor}/{BBOX}/1/{day}')
                    count = csv_count(content)
                    records = list(csv.DictReader(io.StringIO(content.decode('utf-8-sig'))))
                    if any(row['acq_date'] != str(day) for row in records):
                        raise ValueError('firms_returned_wrong_date')
                    west, south, east, north = map(float, BBOX.split(','))
                    if any(not (south <= float(row['latitude']) <= north and west <= float(row['longitude']) <= east) for row in records):
                        raise ValueError('firms_returned_outside_bbox')
                    name = f'{sensor}-{day}.csv'
                    batch.store(name, content, count, 'text/csv',
                                'https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[BBOX]/1/[DATE]', params)
                    if cached:
                        batch.manifest['files'][-1].update(reused_from_batch_id=cached[1], original_ingested_at=cached[2])
                    coverage.append({'sensor': sensor, 'date': str(day), 'file': name, 'records': count})
                    print(f'FIRMS {sensor} {day}: {count} detections', flush=True)
                    day += timedelta(days=1)
        except Exception as error:
            batch.error('historical_fire', error)
        batch.manifest['requested_product_days'] = coverage
        if batch.finish() != 'succeeded':
            raise ValueError('historical_fire_batch_incomplete')

        boundary = Batch('NaturalEarth', conn, s3, {'scale': '1:10m', 'level': 'country'})
        try:
            body = download(BOUNDARY_URL)
            boundary.store('countries.zip', body, 0, 'application/zip', BOUNDARY_URL, {})
            countries = gpd.read_file('zip://' + (boundary.directory / 'countries.zip').as_posix())
            countries['country_code'] = countries['ISO_A2_EH']
            countries = countries.loc[countries.country_code.isin(SEA_COUNTRIES)].copy().to_crs(4326)
            if set(countries.country_code) != SEA_COUNTRIES or not countries.geometry.is_valid.all():
                raise ValueError('incomplete_or_invalid_sea_boundaries')
            countries['country_name'] = countries['ADMIN']
            countries['region_id'] = 'country:' + countries.country_code
            countries['source_batch_id'] = boundary.batch_id
            output = ROOT / 'data/boundaries' / boundary.batch_id
            output.mkdir(parents=True)
            path = output / 'sea_countries.parquet'
            countries[['region_id', 'country_code', 'country_name', 'source_batch_id', 'geometry']].to_parquet(path, index=False)
            s3.put_object(Bucket='silver', Key=f'boundaries/{boundary.batch_id}/sea_countries.parquet', Body=path.read_bytes())
            if s3.get_object(Bucket='silver', Key=f'boundaries/{boundary.batch_id}/sea_countries.parquet')['Body'].read() != path.read_bytes():
                raise ValueError('boundary_s3_mismatch')
            print(f'BOUNDARIES {len(countries)} countries', flush=True)
        except Exception as error:
            boundary.error('boundaries', error)
        if boundary.finish() != 'succeeded':
            raise ValueError('boundary_batch_incomplete')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL Gold sources: {type(error).__name__}', flush=True)
        raise SystemExit(1)
