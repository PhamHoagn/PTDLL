"""Check local infrastructure without printing credentials or creating data."""
import importlib
import io
from pathlib import Path

import boto3
import pandas as pd
import psycopg
import requests
from botocore.config import Config
from dotenv import dotenv_values
from mlflow import MlflowClient


def main():
    config = dotenv_values(Path(__file__).resolve().parent / '.env')
    failed = []

    def check(name, action):
        try:
            result = action()
            print(f'PASS {name}: {result}')
        except Exception as error:
            # Exception strings can contain connection URIs and credentials.
            print(f'FAIL {name}: {type(error).__name__}')
            failed.append(name)

    def packages():
        names = ['numpy', 'pyarrow', 'sqlalchemy', 'geopandas', 'shapely',
                 'pyproj', 'sklearn', 'xgboost', 'mlflow', 'pytest', 'ipykernel']
        for name in names:
            importlib.import_module(name)
        return f'{len(names)} imports OK'

    def parquet():
        buffer = io.BytesIO()
        frame = pd.DataFrame({'station_id': ['check'], 'pm25': [12.5]})
        frame.to_parquet(buffer, index=False)
        buffer.seek(0)
        assert pd.read_parquet(buffer).equals(frame)
        return 'in-memory round trip OK'

    def database():
        with psycopg.connect(host='127.0.0.1', port=config.get('POSTGRES_PORT', '55432'),
                             dbname=config['POSTGRES_DB'], user=config['POSTGRES_USER'],
                             password=config['POSTGRES_PASSWORD'], connect_timeout=10) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT extname FROM pg_extension WHERE extname IN ('postgis','timescaledb')")
                extensions = {row[0] for row in cursor.fetchall()}
                assert extensions == {'postgis', 'timescaledb'}
                cursor.execute("SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_name='environment_observation_hourly'")
                assert cursor.fetchone()[0] == 1
        return 'authentication, extensions, hypertable OK'

    def s3():
        client = boto3.client('s3', endpoint_url=f"http://127.0.0.1:{config.get('MINIO_API_PORT', '9000')}",
                              aws_access_key_id=config['MINIO_ROOT_USER'],
                              aws_secret_access_key=config['MINIO_ROOT_PASSWORD'],
                              region_name='us-east-1',
                              config=Config(connect_timeout=10, read_timeout=10,
                                            retries={'max_attempts': 1}, s3={'addressing_style': 'path'}))
        buckets = {item['Name'] for item in client.list_buckets()['Buckets']}
        required = {'bronze', 'silver', 'gold', 'mlflow'}
        assert required <= buckets
        return ', '.join(sorted(required))

    def mlflow():
        client = MlflowClient(tracking_uri=f"http://127.0.0.1:{config.get('MLFLOW_PORT', '5000')}")
        client.search_experiments(max_results=1)
        return 'tracking API OK'

    def grafana():
        response = requests.get(f"http://127.0.0.1:{config.get('GRAFANA_PORT', '3000')}/api/health", timeout=10)
        response.raise_for_status()
        assert response.json()['database'] == 'ok'
        return 'HTTP and database OK'

    for name, action in [('packages', packages), ('parquet', parquet), ('postgresql', database),
                         ('s3', s3), ('mlflow', mlflow), ('grafana', grafana)]:
        check(name, action)
    for key in ('FIRMS_MAP_KEY', 'OPENAQ_API_KEY'):
        print(f'{key}: ' + ('configured' if config.get(key) else 'not configured'))
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
