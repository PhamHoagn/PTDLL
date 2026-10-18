"""Publish a verified version of retrospective Gold for SQL/Grafana consumers."""
import hashlib
import argparse
import json
import uuid

import pandas as pd
import psycopg
from dotenv import dotenv_values
from psycopg.types.json import Jsonb

from ingest import ROOT

DDL = '''
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.gold_run (
 run_id uuid PRIMARY KEY, created_at timestamptz NOT NULL, row_count integer NOT NULL,
 parquet_sha256 text NOT NULL, report jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.station_hour (
 run_id uuid NOT NULL REFERENCES analytics.gold_run(run_id),
 sensor_id text NOT NULL, station_id text NOT NULL, observed_at timestamptz NOT NULL,
 feature_cutoff_utc timestamptz NOT NULL, country_code text NOT NULL,
 latitude double precision NOT NULL, longitude double precision NOT NULL,
 pm25_ugm3 double precision NOT NULL CHECK(pm25_ugm3 >= 0),
 target_pm25_3h double precision, temperature_c double precision, humidity_pct double precision,
 precipitation_mm double precision, wind_speed_ms double precision, wind_direction_deg double precision,
 fire_detections_25km_24h integer NOT NULL CHECK(fire_detections_25km_24h >= 0),
 fire_detections_50km_24h integer NOT NULL CHECK(fire_detections_50km_24h >= fire_detections_25km_24h),
 fire_detections_100km_24h integer NOT NULL CHECK(fire_detections_100km_24h >= fire_detections_50km_24h),
 frp_sum_100km_24h double precision, nearest_detection_km_within_100km_24h double precision,
 pm25_lag_1h double precision, pm25_lag_3h double precision, pm25_mean_24h double precision,
 pm25_valid_hours_24h integer, complete_model_row boolean NOT NULL,
 is_synthetic boolean NOT NULL CHECK(is_synthetic = false),
 retrospective_only boolean NOT NULL CHECK(retrospective_only = true),
 payload jsonb NOT NULL,
 PRIMARY KEY(run_id, sensor_id, observed_at)
);
CREATE INDEX IF NOT EXISTS station_hour_station_time ON analytics.station_hour(station_id,observed_at);
CREATE OR REPLACE VIEW analytics.latest_station_hour AS
 SELECT h.* FROM analytics.station_hour h
 WHERE h.run_id = (SELECT run_id FROM analytics.gold_run ORDER BY created_at DESC,run_id DESC LIMIT 1);
'''


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--gold-run', type=uuid.UUID)
    args = parser.parse_args()
    path = (ROOT / 'data/gold' / str(args.gold_run) / 'report.json') if args.gold_run else max((ROOT / 'data/gold').glob('*/report.json'), key=lambda p: p.stat().st_mtime)
    report = json.loads(path.read_text(encoding='utf-8'))
    data_path = path.parent / 'station_hour_features.parquet'
    digest = hashlib.sha256(data_path.read_bytes()).hexdigest()
    if digest != report['files'][0]['sha256']:
        raise ValueError('gold_checksum_mismatch')
    frame = pd.read_parquet(data_path)
    if len(frame) != report['rows'] or frame.empty or frame.is_synthetic.any() or not frame.feature_row_complete.all():
        raise ValueError('gold_not_publishable')
    records = json.loads(frame.to_json(orient='records', date_format='iso', date_unit='ns', double_precision=15))
    columns = ['sensor_id', 'station_id', 'observed_at', 'feature_cutoff_utc', 'country_code', 'latitude', 'longitude',
               'pm25_ugm3', 'target_pm25_3h', 'temperature_c', 'humidity_pct', 'precipitation_mm', 'wind_speed_ms',
               'wind_direction_deg', 'fire_detections_25km_24h', 'fire_detections_50km_24h', 'fire_detections_100km_24h',
               'frp_sum_100km_24h', 'nearest_detection_km_within_100km_24h', 'pm25_lag_1h', 'pm25_lag_3h',
               'pm25_mean_24h', 'pm25_valid_hours_24h', 'complete_model_row', 'is_synthetic', 'retrospective_only']
    rows = [(report['run_id'], *(record[col] for col in columns), Jsonb(record)) for record in records]
    env = dotenv_values(ROOT / '.env')
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'), user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'], connect_timeout=10) as conn:
        conn.execute(DDL)
        existing = conn.execute('SELECT parquet_sha256 FROM analytics.gold_run WHERE run_id=%s', (report['run_id'],)).fetchone()
        if existing and existing[0] != digest:
            raise ValueError('existing_gold_run_content_differs')
        conn.execute('INSERT INTO analytics.gold_run VALUES (%s,%s,%s,%s,%s) ON CONFLICT(run_id) DO NOTHING',
                     (report['run_id'], report['created_at'], len(frame), digest, Jsonb(report)))
        names = ','.join(['run_id', *columns, 'payload'])
        placeholders = ','.join(['%s'] * (len(columns)+2))
        with conn.cursor() as cursor:
            cursor.executemany(f'INSERT INTO analytics.station_hour ({names}) VALUES ({placeholders}) ON CONFLICT DO NOTHING', rows)
        restored = conn.execute('SELECT payload FROM analytics.station_hour WHERE run_id=%s ORDER BY sensor_id,observed_at',
                                (report['run_id'],)).fetchall()
        expected = sorted(records, key=lambda r: (r['sensor_id'], r['observed_at']))
        if [row[0] for row in restored] != expected:
            raise ValueError('postgres_gold_roundtrip_mismatch')
        typed = conn.execute(f'SELECT {",".join(columns)} FROM analytics.station_hour WHERE run_id=%s ORDER BY sensor_id,observed_at',
                             (report['run_id'],)).fetchall()
        typed_expected = [tuple(pd.Timestamp(record[col]).to_pydatetime() if col in ('observed_at', 'feature_cutoff_utc')
                                else record[col] for col in columns) for record in expected]
        if typed != typed_expected:
            raise ValueError('postgres_typed_columns_mismatch')
        count = conn.execute('SELECT count(*) FROM analytics.latest_station_hour').fetchone()[0]
    print(f'POSTGRES_GOLD run={report["run_id"]} verified_rows={len(restored)} latest_rows={count} already_present={bool(existing)}')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL PostgreSQL Gold: {type(error).__name__}', flush=True)
        raise SystemExit(1)
