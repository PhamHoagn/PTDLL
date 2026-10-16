"""Discover bounded station candidates and audit one month of actual hourly PM2.5."""
import argparse
import json
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlencode

import pandas as pd
import geopandas as gpd
import psycopg
from shapely.geometry import Point
from dotenv import dotenv_values

from bounded_download import download
from collect_gold_sources import availability_rows
from ingest import Batch, ROOT
from prepare_common_window import quality_mask
from silver import transform
from storage_admin import client

COUNTRIES = ('VN', 'TH', 'ID')
KNOWN_INCONSISTENT = {1304255, 1304268}


def country_matches(location, shape):
    coords = location.get('coordinates') or {}
    try:
        lat, lon = float(coords['latitude']), float(coords['longitude'])
        return bool(shape.covers(Point(lon, lat)))
    except (KeyError, TypeError, ValueError):
        return False


def choose_locations(locations, country, start, end, limit=3):
    eligible = []
    for location in locations:
        first = (location.get('datetimeFirst') or {}).get('utc')
        last = (location.get('datetimeLast') or {}).get('utc')
        coords = location.get('coordinates') or {}
        if (location.get('country', {}).get('code') != country or location.get('isMobile')
                or not first or not last or pd.Timestamp(first) > start or pd.Timestamp(last) < end
                or coords.get('latitude') is None or coords.get('longitude') is None):
            continue
        sensors = [sensor for sensor in location.get('sensors', [])
                   if sensor.get('parameter', {}).get('id') == 2 and sensor['id'] not in KNOWN_INCONSISTENT]
        if sensors:
            eligible.append(location)
    eligible.sort(key=lambda loc: (loc['id'] != 135, not loc.get('isMonitor', False), loc['id']))
    if not eligible:
        return []
    chosen = [eligible.pop(0)]
    # Spread the small pilot geographically; this is not a representative probability sample.
    while eligible and len(chosen) < limit:
        def separation(loc):
            return min((loc['coordinates']['latitude'] - old['coordinates']['latitude']) ** 2
                       + (loc['coordinates']['longitude'] - old['coordinates']['longitude']) ** 2 for old in chosen)
        candidate = max(eligible, key=separation)
        chosen.append(candidate)
        eligible.remove(candidate)
    return chosen


def audit_hours(frame, start, end_exclusive):
    frame = frame.loc[(frame.observed_at >= start) & (frame.observed_at < end_exclusive)].copy()
    expected = int((end_exclusive.value - start.value) // 3_600_000_000_000)
    good = frame.loc[quality_mask(frame)]
    timestamps = set(good.observed_at)
    return {'rows': len(frame), 'observed_hours': int(frame.observed_at.nunique()),
            'expected_hours': expected, 'missing_hours': expected - int(frame.observed_at.nunique()),
            'strict_hours': int(good.observed_at.nunique()),
            'strict_fraction': float(good.observed_at.nunique() / expected),
            'exact_3h_pairs': sum(pd.Timestamp(stamp.value + 10_800_000_000_000, tz='UTC') in timestamps for stamp in timestamps),
            'coverage_warning_rows': int((~frame.coverage_pct.between(0, 100)).sum()),
            'eligible_for_expanded_pilot': bool(good.observed_at.nunique() >= expected * 0.8)}


def api(endpoint, params, key):
    time.sleep(1.1)
    # One attempt per OpenAQ call avoids rapid repeated requests on HTTP 429.
    return download(endpoint + '?' + urlencode(params), headers={'X-API-Key': key}, attempts=1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--start', default='2026-09-11')
    parser.add_argument('--end', default='2026-10-10')
    args = parser.parse_args()
    start = pd.Timestamp(date.fromisoformat(args.start), tz='UTC')
    end_exclusive = pd.Timestamp(date.fromisoformat(args.end) + timedelta(days=1), tz='UTC')
    days = (date.fromisoformat(args.end) - date.fromisoformat(args.start)).days + 1
    if not 1 <= days <= 31:
        raise ValueError('request_must_be_1_to_31_days')
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    run_id = str(uuid.uuid4())
    folder = ROOT / 'data/history' / run_id
    folder.mkdir(parents=True)
    report = {'run_id': run_id, 'created_at': datetime.now(timezone.utc).isoformat(),
              'start_date': args.start, 'end_date': args.end, 'countries_requested': list(COUNTRIES),
              'discovery': [], 'sensors': [], 'failed_sensors': [], 'training_ready': False}
    boundaries = gpd.read_parquet(max((ROOT / 'data/boundaries').glob('*/sea_countries.parquet'), key=lambda p: p.stat().st_mtime))
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'), user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'], autocommit=True, connect_timeout=10) as conn:
        survey = Batch('HistorySurvey', conn, s3, {'start_date': args.start, 'end_date': args.end})
        try:
            body = download(f'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{env["FIRMS_MAP_KEY"]}/all')
            survey.store('firms-availability.txt', body, 0, 'text/plain',
                         'https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/[MAP_KEY]/all', {})
            availability = availability_rows(body)
            fire_start = str((start.to_pydatetime() - timedelta(days=1)).date())
            report['firms_available'] = all(availability[p]['min_date'] <= fire_start and availability[p]['max_date'] >= args.end
                                            for p in ('VIIRS_NOAA20_NRT', 'VIIRS_NOAA21_NRT'))
            if not report['firms_available']:
                raise ValueError('requested_firms_dates_unavailable')
            for country in COUNTRIES:
                locations, pages = [], []
                for page in range(1, 4):
                    params = {'iso': country, 'parameters_id': 2, 'limit': 100, 'page': page, 'order_by': 'id'}
                    endpoint = 'https://api.openaq.org/v3/locations'
                    body = api(endpoint, params, env['OPENAQ_API_KEY'])
                    data = json.loads(body)
                    results = data['results']
                    survey.store(f'locations-page-{country}-{page}.json', body, len(results), 'application/json', endpoint, params)
                    pages.append((body, len(results), endpoint, params))
                    locations.extend(results)
                    if len(results) < 100:
                        break
                shape = boundaries.loc[boundaries.country_code.eq(country)].geometry.iloc[0]
                spatially_valid = [loc for loc in locations if country_matches(loc, shape)]
                chosen = choose_locations(spatially_valid, country, start, pd.Timestamp(end_exclusive.value-1, tz='UTC'))
                report['discovery'].append({'country': country, 'metadata_locations': len(locations),
                                            'page_cap_reached': len(results) == 100, 'selected_ids': [x['id'] for x in chosen],
                                            'country_geometry_mismatch_ids': [loc['id'] for loc in locations if not country_matches(loc, shape)]})
                print(f'DISCOVERY {country}: metadata={len(locations)} selected={[x["id"] for x in chosen]}', flush=True)
                for location in chosen:
                    sensors = sorted([sensor for sensor in location['sensors'] if sensor['parameter']['id'] == 2
                                      and sensor['id'] not in KNOWN_INCONSISTENT], key=lambda sensor: sensor['id'])[:1]
                    for sensor in sensors:
                        batch = Batch('OpenAQ', conn, s3, {'purpose': 'monthly_history', 'history_run': run_id,
                                      'start_date': args.start, 'end_date': args.end, 'location_id': location['id'], 'sensor_id': sensor['id']})
                        try:
                            for number, (body, count, endpoint, params) in enumerate(pages, 1):
                                batch.store(f'locations-page-{country}-{number}.json', body, count, 'application/json', endpoint, params)
                            for page in range(1, 3):
                                params = {'datetime_from': start.isoformat(),
                                          'datetime_to': end_exclusive.isoformat(),
                                          'limit': 1000, 'page': page}
                                endpoint = f'https://api.openaq.org/v3/sensors/{sensor["id"]}/hours'
                                body = api(endpoint, params, env['OPENAQ_API_KEY'])
                                values = json.loads(body)['results']
                                batch.store(f'sensor-{sensor["id"]}-hours-page-{page}.json', body, len(values), 'application/json', endpoint, params)
                                if len(values) < 1000:
                                    break
                            else:
                                raise ValueError('hourly_pagination_cap')
                            payloads = [(batch.manifest, item, (batch.directory / item['name']).read_bytes()) for item in batch.manifest['files']]
                            frames, rejects, _ = transform(payloads)
                            metrics = audit_hours(frames['air_quality'], start, end_exclusive)
                            metrics.update(station_id=f'openaq:{location["id"]}', sensor_id=str(sensor['id']), country_code=country,
                                           station_name=location['name'], latitude=location['coordinates']['latitude'],
                                           longitude=location['coordinates']['longitude'], batch_id=batch.batch_id,
                                           rejected_rows=len(rejects), provider=location.get('provider'), licenses=location.get('licenses'))
                            report['sensors'].append(metrics)
                            print(f'HISTORY {country} station={location["id"]}: strict={metrics["strict_hours"]}/{metrics["expected_hours"]}, pairs={metrics["exact_3h_pairs"]}', flush=True)
                        except Exception as error:
                            batch.error('monthly_hours', error)
                            report['failed_sensors'].append({'sensor_id': sensor['id'], 'error': type(error).__name__})
                        batch.finish()
        except Exception as error:
            survey.error('survey', error)
        report['survey_status'] = survey.finish()
    report['selected_for_weather'] = [item['station_id'] for item in report['sensors'] if item['eligible_for_expanded_pilot']]
    body = json.dumps(report, ensure_ascii=False, indent=2).encode('utf-8')
    (folder / 'report.json').write_bytes(body)
    s3.put_object(Bucket='silver', Key=f'history/{run_id}/report.json', Body=body)
    print(f'HISTORY_REPORT {folder / "report.json"}', flush=True)
    print(f'ELIGIBLE_STATIONS {report["selected_for_weather"]}', flush=True)
    if report['survey_status'] != 'succeeded' or report['failed_sensors']:
        raise ValueError('history_survey_incomplete_see_report')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL expanded history: {type(error).__name__}', flush=True)
        raise SystemExit(1)
