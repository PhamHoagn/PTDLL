"""Collect Natural Earth independently of the availability of the FIRMS service."""
import geopandas as gpd
import psycopg
from dotenv import dotenv_values

from ingest import Batch, ROOT, SEA_COUNTRIES, fetch
from storage_admin import client
from bounded_download import download

URL = 'https://naciscdn.org/naturalearth/10m/cultural/ne_10m_admin_0_countries.zip'


def main():
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], autocommit=True, connect_timeout=10) as conn:
        batch = Batch('NaturalEarth', conn, s3, {'scale': '1:10m', 'level': 'country'})
        try:
            body = download(URL)
            batch.store('countries.zip', body, 0, 'application/zip', URL, {})
            countries = gpd.read_file('zip://' + (batch.directory / 'countries.zip').as_posix())
            countries['country_code'] = countries['ISO_A2_EH']
            countries = countries.loc[countries.country_code.isin(SEA_COUNTRIES)].copy().to_crs(4326)
            if set(countries.country_code) != SEA_COUNTRIES or not countries.geometry.is_valid.all():
                raise ValueError('incomplete_or_invalid_sea_boundaries')
            countries['country_name'] = countries['ADMIN']
            countries['region_id'] = 'country:' + countries.country_code
            countries['source_batch_id'] = batch.batch_id
            output = ROOT / 'data/boundaries' / batch.batch_id
            output.mkdir(parents=True)
            path = output / 'sea_countries.parquet'
            result = countries[['region_id', 'country_code', 'country_name', 'source_batch_id', 'geometry']]
            result.to_parquet(path, index=False)
            restored = gpd.read_parquet(path)
            if len(restored) != 11 or not restored.geometry.geom_equals(result.geometry).all():
                raise ValueError('boundary_parquet_roundtrip_mismatch')
            key = f'boundaries/{batch.batch_id}/sea_countries.parquet'
            s3.put_object(Bucket='silver', Key=key, Body=path.read_bytes())
            if s3.get_object(Bucket='silver', Key=key)['Body'].read() != path.read_bytes():
                raise ValueError('boundary_s3_mismatch')
            print(f'BOUNDARIES {len(countries)} countries', flush=True)
        except Exception as error:
            batch.error('boundaries', error)
        if batch.finish() != 'succeeded':
            raise ValueError('boundary_batch_incomplete')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL boundaries: {type(error).__name__}', flush=True)
        raise SystemExit(1)
