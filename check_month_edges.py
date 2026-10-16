"""Verify end-of-window hourly API semantics and archive missing boundary observations."""
import json
from datetime import date, timedelta

import pandas as pd
import psycopg
from dotenv import dotenv_values

from expand_history import api
from ingest import Batch, ROOT
from storage_admin import client


def main():
    path = max((ROOT / 'data/history').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    history = json.loads(path.read_text(encoding='utf-8'))
    end = pd.Timestamp(date.fromisoformat(history['end_date'])+timedelta(days=1), tz='UTC')
    start = pd.Timestamp(end.value-7_200_000_000_000, tz='UTC')
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'), user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'], autocommit=True, connect_timeout=10) as conn:
        for station in history['sensors']:
            if not station['eligible_for_expanded_pilot']:
                continue
            previous_path = next((ROOT / 'data/bronze/OpenAQ').rglob(station['batch_id'] + '/manifest.json'))
            previous = json.loads(previous_path.read_text(encoding='utf-8'))
            batch = Batch('OpenAQ', conn, s3, {'purpose': 'monthly_end_boundary_check', 'history_run': history['run_id'],
                          'station_id': station['station_id'], 'sensor_id': station['sensor_id']})
            try:
                for item in previous['files']:
                    if item['name'].startswith('locations-page-'):
                        batch.store(item['name'], (previous_path.parent/item['name']).read_bytes(), item['records'],
                                    'application/json', item['endpoint'], item['params'])
                params = {'datetime_from': start.isoformat(), 'datetime_to': end.isoformat(), 'limit': 1000, 'page': 1}
                endpoint = f'https://api.openaq.org/v3/sensors/{station["sensor_id"]}/hours'
                body = api(endpoint, params, env['OPENAQ_API_KEY'])
                values = json.loads(body)['results']
                batch.store(f'sensor-{station["sensor_id"]}-hours-page-1.json', body, len(values), 'application/json', endpoint, params)
                periods = [r['period']['datetimeFrom']['utc'] for r in values]
                print(f'EDGE {station["station_id"]}: observed_at={periods}', flush=True)
            except Exception as error:
                batch.error('boundary_check', error)
            if batch.finish() != 'succeeded':
                raise ValueError('month_edge_check_failed')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL month edge: {type(error).__name__}')
        raise SystemExit(1)
