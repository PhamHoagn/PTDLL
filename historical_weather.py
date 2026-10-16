"""Fetch bounded ERA5 reanalysis over the PM2.5 window with publication lag."""
from datetime import timedelta

import pandas as pd
import psycopg
from dotenv import dotenv_values

from ingest import Batch, ROOT, fetch, utc_now
from storage_admin import client


def main():
    report = max((ROOT / 'data' / 'silver').glob('*/quality_report.json'), key=lambda path: path.stat().st_mtime)
    air = pd.read_parquet(report.parent / 'air_quality.parquet')
    if air.empty:
        raise ValueError('no_air_quality')
    start = air.observed_at.min().date()
    # Keep one extra day beyond documented lag because the newest day can be incomplete.
    end = min(air.observed_at.max().date(), (utc_now() - timedelta(days=6)).date())
    if start > end or (end - start).days > 30:
        raise ValueError('invalid_archive_window')
    targets = air[['station_id', 'latitude', 'longitude']].drop_duplicates('station_id')
    env = dotenv_values(ROOT / '.env')
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], autocommit=True) as conn:
        batch = Batch('OpenMeteoArchive', conn, client(), {'start_date': str(start), 'end_date': str(end),
                                                       'model': 'era5', 'publication_lag_days': 5, 'extra_safety_day': 1})
        for row in targets.itertuples(index=False):
            try:
                params = {'latitude': row.latitude, 'longitude': row.longitude,
                          'start_date': str(start), 'end_date': str(end), 'models': 'era5',
                          'timezone': 'UTC', 'wind_speed_unit': 'ms',
                          'hourly': 'temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m'}
                endpoint = 'https://archive-api.open-meteo.com/v1/archive'
                response = fetch(endpoint, params)
                data = response.json()
                name = row.station_id.split(':')[-1]
                batch.store(f'location-{name}.json', response.content, len(data['hourly']['time']),
                            'application/json', endpoint, params)
                print(f'ERA5 station={row.station_id} hours={len(data["hourly"]["time"])}', flush=True)
            except Exception as error:
                batch.error(row.station_id, error)
        batch.manifest['weather_kind'] = 'era5_reanalysis; retrospective, not real-time available'
        status = batch.finish()
        print(f'PERIOD {start} through {end} UTC', flush=True)
        return 0 if status == 'succeeded' else 1


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f'FAIL historical weather: {type(error).__name__}')
        raise SystemExit(1)
