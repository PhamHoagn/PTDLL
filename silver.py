"""Normalize verified Bronze payloads into versioned Silver Parquet datasets."""
import hashlib
import html
import json
import math
import uuid
from pathlib import Path

import pandas as pd
import psycopg
from dotenv import dotenv_values

from ingest import SEA_COUNTRIES
from storage_admin import client

ROOT = Path(__file__).resolve().parent
SCHEMAS = {
    'stations': ['station_id', 'station_name', 'country_code', 'latitude', 'longitude', 'source', 'source_batch_id', 'source_file', 'ingested_at', 'is_synthetic'],
    'air_quality': ['observed_at', 'period_end', 'station_id', 'sensor_id', 'pm25_ugm3', 'latitude', 'longitude', 'has_flags', 'coverage_pct', 'complete_pct', 'expected_interval', 'observed_interval', 'source', 'source_batch_id', 'source_file', 'ingested_at', 'is_synthetic'],
    'weather': ['observed_at', 'station_id', 'latitude', 'longitude', 'grid_latitude', 'grid_longitude', 'temperature_c', 'humidity_pct', 'precipitation_mm', 'wind_speed_ms', 'wind_direction_deg', 'weather_kind', 'weather_model', 'valid_at_or_after_ingestion', 'source', 'source_batch_id', 'source_file', 'ingested_at', 'is_synthetic'],
    'fire': ['observed_at', 'latitude', 'longitude', 'frp', 'confidence', 'satellite', 'instrument', 'source', 'source_batch_id', 'source_file', 'ingested_at', 'is_synthetic'],
}
KEYS = {'stations': ['station_id'], 'air_quality': ['sensor_id', 'observed_at'],
        'weather': ['station_id', 'observed_at', 'weather_kind', 'weather_model'], 'fire': ['satellite', 'instrument', 'latitude', 'longitude', 'observed_at']}


def number(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError('non_finite_value')
    return result


def coordinate(latitude, longitude):
    lat, lon = number(latitude), number(longitude)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError('invalid_coordinate')
    return lat, lon


def utc(value, allow_naive=False):
    result = pd.Timestamp(value)
    if pd.isna(result):
        raise ValueError('missing_timestamp')
    if result.tzinfo is None:
        if not allow_naive:
            raise ValueError('timezone_missing')
        return result.tz_localize('UTC')
    return result.tz_convert('UTC')


def pm25(value, unit):
    normalized = unit.replace('μ', 'u').replace('µ', 'u').replace('³', '3').replace(' ', '').lower()
    factors = {'ug/m3': 1, 'mg/m3': 1000}
    if normalized not in factors:
        raise ValueError('unsupported_pm25_unit')
    result = number(value) * factors[normalized]
    if result < 0:
        raise ValueError('negative_pm25')
    return result


def provenance(manifest, item):
    return {'source': manifest['source'], 'source_batch_id': manifest['batch_id'],
            'source_file': item['name'], 'ingested_at': utc(item['ingested_at']),
            'is_synthetic': bool(manifest.get('is_synthetic', False))}


def load_payloads():
    payloads = []
    for path in sorted((ROOT / 'data' / 'bronze').rglob('manifest.json')):
        manifest = json.loads(path.read_text(encoding='utf-8'))
        if manifest['source'] not in ('OpenAQ', 'NASA_FIRMS', 'OpenMeteo', 'OpenMeteoArchive'):
            continue
        if manifest['status'] != 'succeeded':
            continue
        for item in manifest['files']:
            payload = (path.parent / item['name']).read_bytes()
            if hashlib.sha256(payload).hexdigest() != item['sha256']:
                raise ValueError('bronze_checksum_mismatch')
            payloads.append((manifest, item, payload))
    if not payloads:
        raise ValueError('no_successful_bronze_batches')
    return payloads


def transform(payloads):
    rows = {name: [] for name in SCHEMAS}
    quarantine = []
    sensors, stations = {}, {}
    filtered = 0

    def reject(kind, prov, record, error):
        quarantine.append({'dataset': kind, 'source_batch_id': prov['source_batch_id'],
                           'source_file': prov['source_file'], 'reason': str(error) if isinstance(error, ValueError) else type(error).__name__,
                           'record': json.dumps(record, ensure_ascii=False, default=str)})

    for manifest, item, payload in payloads:
        if manifest['source'] != 'OpenAQ' or not item['name'].startswith('locations-page-'):
            continue
        prov = provenance(manifest, item)
        for record in json.loads(payload)['results']:
            if (record.get('country') or {}).get('code') not in SEA_COUNTRIES:
                filtered += 1
                continue
            try:
                lat, lon = coordinate(record['coordinates']['latitude'], record['coordinates']['longitude'])
                station = {'station_id': f"openaq:{record['id']}", 'station_name': record.get('name'),
                           'country_code': record['country']['code'], 'latitude': lat, 'longitude': lon, **prov}
                rows['stations'].append(station)
                current = stations.get(record['id'])
                if current is None or prov['ingested_at'] >= current['ingested_at']:
                    stations[record['id']] = station
                for sensor in record.get('sensors', []):
                    if (sensor.get('parameter') or {}).get('id') == 2:
                        existing = sensors.get(sensor['id'])
                        if existing is None or prov['ingested_at'] >= existing['ingested_at']:
                            sensors[sensor['id']] = station
            except (ValueError, KeyError, TypeError) as error:
                reject('stations', prov, record, error)

    for manifest, item, payload in payloads:
        prov = provenance(manifest, item)
        if manifest['source'] == 'OpenAQ' and '-hours-page-' in item['name']:
            sensor_id = int(item['name'].split('-')[1])
            for record in json.loads(payload)['results']:
                try:
                    station = sensors[sensor_id]
                    start = utc(record['period']['datetimeFrom']['utc'])
                    end = utc(record['period']['datetimeTo']['utc'])
                    if end.value - start.value != 3_600_000_000_000:
                        raise ValueError('not_one_hour_interval')
                    if record['parameter']['id'] != 2:
                        raise ValueError('not_pm25')
                    value = pm25(record['value'], record['parameter']['units'])
                    rows['air_quality'].append({'observed_at': start, 'period_end': end,
                        'station_id': station['station_id'], 'sensor_id': str(sensor_id), 'pm25_ugm3': value,
                        'latitude': station['latitude'], 'longitude': station['longitude'],
                        'has_flags': bool((record.get('flagInfo') or {}).get('hasFlags', False)),
                        'coverage_pct': (record.get('coverage') or {}).get('percentCoverage'),
                        'complete_pct': (record.get('coverage') or {}).get('percentComplete'),
                        'expected_interval': (record.get('coverage') or {}).get('expectedInterval'),
                        'observed_interval': (record.get('coverage') or {}).get('observedInterval'), **prov})
                except (ValueError, KeyError, TypeError) as error:
                    reject('air_quality', prov, record, error)
        elif manifest['source'] in ('OpenMeteo', 'OpenMeteoArchive'):
            data = json.loads(payload)
            if data.get('utc_offset_seconds') != 0:
                raise ValueError('weather_timezone_not_utc')
            name = item['name'][len('location-'):-len('.json')]
            station = stations.get(int(name)) if name.isdigit() else None
            station_id = station['station_id'] if station else name
            lat, lon = coordinate(item['params']['latitude'], item['params']['longitude'])
            grid_lat, grid_lon = coordinate(data['latitude'], data['longitude'])
            units, hourly = data['hourly_units'], data['hourly']
            if units['temperature_2m'] != '°C' or units['relative_humidity_2m'] != '%' or units['precipitation'] != 'mm' or units['wind_direction_10m'] != '°':
                raise ValueError('unsupported_weather_units')
            factors = {'m/s': 1, 'km/h': 1/3.6, 'mph': 0.44704, 'kn': 0.514444}
            if units['wind_speed_10m'] not in factors:
                raise ValueError('unsupported_wind_unit')
            fields = {'temperature_c': 'temperature_2m', 'humidity_pct': 'relative_humidity_2m',
                      'precipitation_mm': 'precipitation', 'wind_speed_ms': 'wind_speed_10m', 'wind_direction_deg': 'wind_direction_10m'}
            if any(len(hourly[key]) != len(hourly['time']) for key in fields.values()):
                raise ValueError('weather_array_length_mismatch')
            for index, timestamp in enumerate(hourly['time']):
                record = {field: hourly[key][index] for field, key in fields.items()}
                try:
                    if any(value is None for value in record.values()):
                        raise ValueError('missing_weather_value')
                    values = {field: number(value) for field, value in record.items()}
                    values['wind_speed_ms'] *= factors[units['wind_speed_10m']]
                    if not 0 <= values['humidity_pct'] <= 100 or values['precipitation_mm'] < 0 or values['wind_speed_ms'] < 0 or not 0 <= values['wind_direction_deg'] <= 360:
                        raise ValueError('invalid_weather_range')
                    stamp = utc(timestamp, allow_naive=True)
                    rows['weather'].append({'observed_at': stamp, 'station_id': station_id,
                        'latitude': lat, 'longitude': lon, 'grid_latitude': grid_lat, 'grid_longitude': grid_lon,
                        'weather_kind': 'reanalysis' if manifest['source'] == 'OpenMeteoArchive' else 'model_output',
                        'weather_model': item['params'].get('models', 'best_match'),
                        'valid_at_or_after_ingestion': stamp >= prov['ingested_at'],
                        **values, **prov})
                except (ValueError, KeyError, TypeError) as error:
                    reject('weather', prov, {'time': timestamp, **record}, error)
        elif manifest['source'] == 'NASA_FIRMS':
            if not item['name'].endswith('.csv'):
                continue
            import csv
            import io
            for record in csv.DictReader(io.StringIO(payload.decode('utf-8-sig'))):
                try:
                    lat, lon = coordinate(record['latitude'], record['longitude'])
                    clock = str(record['acq_time']).zfill(4)
                    stamp = utc(f"{record['acq_date']}T{clock[:2]}:{clock[2:]}:00Z")
                    frp = number(record['frp'])
                    if frp < 0:
                        raise ValueError('negative_frp')
                    rows['fire'].append({'observed_at': stamp, 'latitude': lat, 'longitude': lon,
                        'frp': frp, 'confidence': record.get('confidence'), 'satellite': item['params']['sensor'],
                        'instrument': record.get('instrument', 'VIIRS'), **prov})
                except (ValueError, KeyError, TypeError) as error:
                    reject('fire', prov, record, error)

    frames, summary = {}, {}
    for name, columns in SCHEMAS.items():
        frame = pd.DataFrame(rows[name], columns=columns)
        for col in ['observed_at', 'period_end', 'ingested_at']:
            if col in frame:
                frame[col] = pd.to_datetime(frame[col], utc=True)
        for col in ['latitude', 'longitude', 'grid_latitude', 'grid_longitude', 'pm25_ugm3', 'coverage_pct', 'complete_pct', 'temperature_c', 'humidity_pct', 'precipitation_mm', 'wind_speed_ms', 'wind_direction_deg', 'frp']:
            if col in frame:
                frame[col] = pd.to_numeric(frame[col], errors='raise').astype('float64')
        for col in ['is_synthetic', 'has_flags', 'valid_at_or_after_ingestion']:
            if col in frame:
                frame[col] = frame[col].astype('bool')
        before = len(frame)
        frame = frame.sort_values(['ingested_at', 'source_batch_id', 'source_file'], kind='stable').drop_duplicates(KEYS[name], keep='last').reset_index(drop=True)
        summary[name] = {'valid_before_dedup': before, 'duplicates_removed': before-len(frame), 'output_rows': len(frame),
                         'rejected_rows': sum(item['dataset'] == name for item in quarantine)}
        if name == 'air_quality':
            summary[name]['flagged_rows_retained'] = int(frame['has_flags'].sum())
            summary[name]['coverage_outside_0_100'] = int(((frame.coverage_pct < 0) | (frame.coverage_pct > 100)).sum())
        frames[name] = frame
    return frames, quarantine, {'datasets': summary, 'metadata_outside_sea_filtered': filtered}


def write_outputs(frames, quarantine, summary, payloads):
    run_id = str(uuid.uuid4())
    output = ROOT / 'data' / 'silver' / run_id
    output.mkdir(parents=True, exist_ok=False)
    s3 = client()
    files = []
    for name, frame in frames.items():
        path = output / f'{name}.parquet'
        frame.to_parquet(path, index=False)
        restored = pd.read_parquet(path)
        pd.testing.assert_frame_equal(frame, restored)
        body = path.read_bytes()
        key = f'{name}/run_id={run_id}/data.parquet'
        s3.put_object(Bucket='silver', Key=key, Body=body)
        actual = s3.get_object(Bucket='silver', Key=key)['Body'].read()
        assert actual == body
        files.append({'dataset': name, 'key': key, 'rows': len(frame), 'sha256': hashlib.sha256(body).hexdigest()})
    rejects = pd.DataFrame(quarantine, columns=['dataset', 'source_batch_id', 'source_file', 'reason', 'record'])
    rejects.to_parquet(output / 'quarantine.parquet', index=False)
    s3.put_object(Bucket='silver', Key=f'quarantine/run_id={run_id}/data.parquet', Body=(output / 'quarantine.parquet').read_bytes())
    report = {'run_id': run_id, 'created_at': pd.Timestamp.now(tz='UTC').isoformat(), **summary,
              'bronze_batches': sorted({manifest['batch_id'] for manifest, _, _ in payloads}), 'files': files}
    body = json.dumps(report, indent=2).encode('utf-8')
    (output / 'quality_report.json').write_bytes(body)
    s3.put_object(Bucket='silver', Key=f'reports/{run_id}.json', Body=body, ContentType='application/json')
    (output / 'report.html').write_text(render_report(frames, report), encoding='utf-8')
    env = dotenv_values(ROOT / '.env')
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB']) as conn:
        warning_rows = summary['datasets']['air_quality'].get('coverage_outside_0_100', 0)
        warning_rows += summary['datasets']['air_quality'].get('flagged_rows_retained', 0)
        for batch_id in report['bronze_batches']:
            conn.execute("INSERT INTO data_quality_result(batch_id,rule_name,status,affected_rows,details) VALUES (%s,%s,%s,%s,%s::jsonb)",
                         (batch_id, 'silver_transform', 'warning' if quarantine or warning_rows else 'passed', len(quarantine) + warning_rows,
                          json.dumps({'scope': 'full Silver run', 'run_id': run_id, 'summary': summary})))
        # Correct any earlier report status that omitted source coverage warnings.
        conn.execute("""UPDATE data_quality_result SET status='warning',
            affected_rows=GREATEST(affected_rows, (details->'summary'->'datasets'->'air_quality'->>'coverage_outside_0_100')::bigint)
            WHERE rule_name='silver_transform'
            AND (details->'summary'->'datasets'->'air_quality'->>'coverage_outside_0_100')::bigint > 0""")
    print(json.dumps(report['datasets'], indent=2), flush=True)
    print(f'REPORT {output / "report.html"}', flush=True)
    return output


def render_report(frames, report):
    stats = pd.DataFrame(report['datasets']).T.to_html()
    air = frames['air_quality']
    stats_air = air.groupby('station_id')['pm25_ugm3'].agg(['count', 'min', 'mean', 'max']).round(2).to_html()
    preview = air[['observed_at', 'station_id', 'pm25_ugm3', 'has_flags']].head(15).to_html(index=False)
    return f'''<!doctype html><html lang="vi"><meta charset="utf-8"><title>Kết quả Silver</title>
<style>body{{font:16px system-ui;max-width:1100px;margin:40px auto;padding:0 24px;color:#172b4d}}table{{border-collapse:collapse;width:100%;margin:20px 0}}th,td{{border:1px solid #d8dee8;padding:10px;text-align:left}}th{{background:#edf2f7}}code{{background:#edf2f7;padding:3px}}</style>
<h1>Kết quả xử lý Silver</h1><p>Run: <code>{html.escape(report['run_id'])}</code></p>
<p>Bronze đã được kiểm tra SHA256. Silver chuẩn hóa UTC, đơn vị, kiểm tra miền giá trị và loại trùng. File lỗi nằm trong quarantine.</p>
<p><strong>Cảnh báo coverage:</strong> {report['datasets']['air_quality'].get('coverage_outside_0_100', 0)} số đo có coverage ngoài 0–100%. Giữ nguyên giá trị nguồn để kiểm tra, chưa dùng trường này để lọc tập học máy.</p>
<h2>Số bản ghi theo tập dữ liệu</h2>{stats}<h2>PM2.5 theo trạm — µg/m³</h2>{stats_air}
<h2>Mẫu dữ liệu PM2.5</h2>{preview}<p>Dữ liệu thời tiết là đầu ra mô hình, có thể chứa dự báo. Flag và coverage của OpenAQ được giữ lại để đánh giá chất lượng. Fire rỗng nghĩa là response vừa tải có 0 bản ghi, chưa phải kết luận về cháy trong toàn vùng.</p>
<p>Đây là báo cáo lô thử; chưa có Gold, mô hình dự báo hay kết luận khoa học.</p></html>'''


if __name__ == '__main__':
    try:
        payloads = load_payloads()
        frames, quarantine, summary = transform(payloads)
        write_outputs(frames, quarantine, summary, payloads)
    except Exception as error:
        print(f'FAIL Silver: {type(error).__name__}: {str(error)[:150]}', flush=True)
        raise SystemExit(1)
