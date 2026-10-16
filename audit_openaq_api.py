"""Inspect source measurements for the coverage anomaly."""
import json
from datetime import timedelta

import pandas as pd
import psycopg
from dotenv import dotenv_values

from ingest import ROOT, Batch, fetch, iso
from storage_admin import client


def main():
    env = dotenv_values(ROOT / '.env')
    headers = {'X-API-Key': env['OPENAQ_API_KEY']}
    summaries = []
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], autocommit=True) as conn:
        batch = Batch('OpenAQ_Audit', conn, client(), {'purpose': 'coverage anomaly verification'})
        for sensor_id in ('1304255', '1304268', '5077838'):
            try:
                source = next((ROOT / 'data' / 'bronze' / 'OpenAQ').rglob(f'sensor-{sensor_id}-hours-page-1.json'))
                hourly = json.loads(source.read_text(encoding='utf-8'))['results']
                start = pd.Timestamp(hourly[0]['period']['datetimeFrom']['utc'])
                params = {'datetime_from': iso(start), 'datetime_to': iso(start + timedelta(hours=23)), 'limit': 100}
                metadata_endpoint = f'https://api.openaq.org/v3/sensors/{sensor_id}'
                response = fetch(metadata_endpoint, headers=headers)
                batch.store(f'sensor-{sensor_id}-metadata.json', response.content, 1,
                            'application/json', metadata_endpoint, {})
                endpoint = f'https://api.openaq.org/v3/sensors/{sensor_id}/measurements'
                response = fetch(endpoint, params, headers)
                values = response.json()['results']
                batch.store(f'sensor-{sensor_id}-raw.json', response.content, len(values),
                            'application/json', endpoint, params)
                summaries.append({'sensor_id': sensor_id, 'raw_count': len(values), 'raw_sample': values[:2]})
            except Exception as error:
                batch.error(sensor_id, error)
        status = batch.finish()
    path = ROOT / 'data' / 'quality' / 'openaq_api_audit.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summaries, indent=2), encoding='utf-8')
    print(json.dumps(summaries, indent=2))
    return 0 if status == 'succeeded' else 1


if __name__ == '__main__':
    raise SystemExit(main())
