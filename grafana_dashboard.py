"""Build, publish and verify the Vietnamese historical-data Grafana dashboard."""
import argparse
import copy
import json
import sys
from datetime import timedelta

import psycopg
import requests
from dotenv import dotenv_values

from ingest import ROOT

UID = 'ptdll-history-v1'
DS = {'type': 'postgres', 'uid': 'wildfire-pm25-postgres'}
FILTER = "h.station_id IN (${station:sqlstring}) AND h.observed_at >= to_timestamp(${__from}/1000.0) AND h.observed_at < to_timestamp(${__to}/1000.0)"
SOURCE = '''WITH sources AS (
 SELECT s->>'station_id' AS station_id, s->>'station_name' AS station_name,
        s->'provider'->>'name' AS provider,
        (s->>'expected_hours')::int AS expected_hours
 FROM analytics.gold_run r, jsonb_array_elements(r.report->'station_sources') s
 WHERE r.run_id=(SELECT run_id FROM analytics.gold_run ORDER BY created_at DESC,run_id DESC LIMIT 1)
)
'''


def panel(number, title, kind, x, y, w, h, sql=None, unit='none', description=''):
    result = {'id': number, 'title': title, 'type': kind, 'gridPos': {'x': x, 'y': y, 'w': w, 'h': h},
              'description': description, 'fieldConfig': {'defaults': {'unit': unit,
              'color': {'mode': 'palette-classic'}, 'mappings': [], 'thresholds': {'mode': 'absolute', 'steps': [{'color': 'blue', 'value': None}]}}, 'overrides': []}}
    if sql:
        result['datasource'] = DS
        result['targets'] = [{'refId': 'A', 'datasource': DS, 'rawSql': sql, 'rawQuery': True,
                              'editorMode': 'code', 'format': 'time_series' if kind == 'timeseries' else 'table'}]
    if kind == 'stat':
        result['options'] = {'reduceOptions': {'calcs': ['lastNotNull'], 'fields': '', 'values': False},
                             'orientation': 'auto', 'textMode': 'value', 'colorMode': 'value', 'graphMode': 'none', 'justifyMode': 'center'}
    elif kind == 'timeseries':
        result['fieldConfig']['defaults']['custom'] = {'drawStyle': 'line', 'lineInterpolation': 'linear',
                'lineWidth': 1.5, 'fillOpacity': 8, 'spanNulls': False, 'showPoints': 'never',
                'axisPlacement': 'auto', 'axisLabel': '', 'stacking': {'mode': 'none', 'group': 'A'}}
        result['options'] = {'legend': {'displayMode': 'list', 'placement': 'bottom', 'showLegend': True},
                             'tooltip': {'mode': 'multi', 'sort': 'desc'}}
    return result


def series_sql(expression):
    return SOURCE + f''', bounds AS (SELECT min(observed_at) lo,max(observed_at) hi FROM analytics.latest_station_hour),
    stations AS (SELECT DISTINCT h.station_id,h.sensor_id,s.station_name FROM analytics.latest_station_hour h
                 JOIN sources s USING(station_id) WHERE h.station_id IN (${{station:sqlstring}})),
    hours AS (SELECT generate_series(lo,hi,interval '1 hour') time FROM bounds)
    SELECT g.time, s.station_name AS metric, {expression} AS value
    FROM hours g CROSS JOIN stations s LEFT JOIN analytics.latest_station_hour h
      ON h.sensor_id=s.sensor_id AND h.observed_at=g.time
    WHERE g.time >= to_timestamp(${{__from}}/1000.0) AND g.time < to_timestamp(${{__to}}/1000.0)
    ORDER BY g.time,s.station_name'''


def build_dashboard(start, end, created):
    panels = []
    intro = panel(1, 'PM2.5 & điểm nóng vệ tinh · Dữ liệu lịch sử', 'text', 0, 0, 24, 3)
    intro['options'] = {'mode': 'markdown', 'content':
        f'**Quan sát lịch sử · {start:%d/%m/%Y} – {(end-timedelta(days=1)):%d/%m/%Y} · UTC**  \n'
        'Chọn trạm, bán kính và thời gian ở phía trên. Đường biểu diễn để trống khi thiếu giờ đo. '
        '**Chưa có dự báo mô hình.** Điểm nóng là lần phát hiện vệ tinh, không phải số vụ cháy độc lập.'}
    panels.append(intro)
    for spec in [
        (2, 'Giờ đo trong khoảng chọn', f'SELECT count(*) AS "Giờ đo" FROM analytics.latest_station_hour h WHERE {FILTER}', 'none'),
        (3, 'Trạm có dữ liệu', f'SELECT count(DISTINCT station_id) AS "Trạm" FROM analytics.latest_station_hour h WHERE {FILTER}', 'none'),
        (4, 'PM2.5 trung bình · µg/m³', f'SELECT avg(pm25_ugm3) AS "PM2.5" FROM analytics.latest_station_hour h WHERE {FILTER}', 'suffix: µg/m³'),
        (5, 'Giờ đo cuối · UTC', f'SELECT extract(epoch FROM max(observed_at))*1000 AS "UTC" FROM analytics.latest_station_hour h WHERE {FILTER}', 'dateTimeAsIso')]:
        p = panel(spec[0], spec[1], 'stat', (spec[0]-2)*6, 3, 6, 4, spec[2], spec[3])
        if spec[0] == 4:
            p['description'] = 'Trung bình các dòng trong khoảng chọn; không phải AQI hoặc mức phân loại sức khỏe.'
            p['fieldConfig']['defaults']['decimals'] = 1
        panels.append(p)
    map_sql = SOURCE + f'''SELECT s.station_name AS "Trạm", h.country_code AS "Quốc gia",
      h.latitude,h.longitude,avg(h.pm25_ugm3) AS "PM2.5 TB",count(*) AS "Giờ đo"
      FROM analytics.latest_station_hour h JOIN sources s USING(station_id)
      WHERE {FILTER} GROUP BY s.station_name,h.country_code,h.latitude,h.longitude'''
    p = panel(6, 'Vị trí trạm · PM2.5 trung bình', 'geomap', 0, 7, 8, 10, map_sql,
              description='Mỗi điểm là một trạm. Màu là thang PM2.5 liên tục, không phải AQI. Nền bản đồ cần Internet.')
    p['fieldConfig']['defaults']['color'] = {'mode': 'continuous-BlPu'}
    p['fieldConfig']['defaults']['decimals'] = 1
    p['options'] = {'view': {'id': 'coords', 'lat': 16, 'lon': 104, 'zoom': 4},
        'basemap': {'type': 'osm-standard', 'name': 'OpenStreetMap', 'config': {}},
        'mapLayers': [{'type': 'markers', 'name': 'Trạm PM2.5',
          'location': {'mode': 'coords', 'latitude': 'latitude', 'longitude': 'longitude'},
          'config': {'showLegend': True, 'style': {'color': {'field': 'PM2.5 TB', 'fixed': 'blue'},
                     'size': {'fixed': 10, 'min': 5, 'max': 15}, 'opacity': 0.9, 'rotation': {'fixed': 0},
                     'textConfig': {'fontSize': 12}, 'symbol': {'fixed': 'img/icons/marker/circle.svg', 'mode': 'fixed'}}}}],
        'controls': {'showZoom': True, 'mouseWheelZoom': False, 'showAttribution': True, 'showScale': True},
        'tooltip': {'mode': 'details'}}
    panels.append(p)
    panels.append(panel(7, 'PM2.5 theo giờ · µg/m³', 'timeseries', 8, 7, 16, 10,
                        series_sql('h.pm25_ugm3'), 'suffix: µg/m³', 'Giờ là đầu khoảng đo UTC; không nội suy giờ thiếu.'))
    fire = "CASE ${radius:sqlstring} WHEN '25' THEN h.fire_detections_25km_24h WHEN '50' THEN h.fire_detections_50km_24h ELSE h.fire_detections_100km_24h END"
    panels.append(panel(8, 'Điểm nóng trong ${radius} km · cửa sổ 24 giờ', 'timeseries', 0, 17, 12, 8,
                        series_sql(fire), 'none', 'Tổng lần phát hiện NOAA-20/21 trong 24 giờ trước cuối giờ đo. Cửa sổ chồng lấp: không cộng các giờ thành tổng tháng. Không có phát hiện không chứng minh không có cháy.'))
    panels.append(panel(9, 'Nhiệt độ · ERA5 hồi cứu', 'timeseries', 12, 17, 12, 8, series_sql('h.temperature_c'), 'celsius'))
    panels.append(panel(10, 'Tốc độ gió · ERA5 hồi cứu', 'timeseries', 0, 25, 12, 8, series_sql('h.wind_speed_ms'), 'velocityms'))
    panels.append(panel(11, 'Độ ẩm · ERA5 hồi cứu', 'timeseries', 12, 25, 12, 8, series_sql('h.humidity_pct'), 'percent'))
    quality = SOURCE + '''SELECT s.station_name AS "Trạm",h.country_code AS "Quốc gia",s.provider AS "Nguồn",
      max(s.expected_hours) AS "Giờ kỳ vọng",count(*) AS "Giờ hợp lệ",
      max(s.expected_hours)-count(*) AS "Giờ thiếu",round(100.0*count(*)/max(s.expected_hours),2) AS "Độ đầy đủ (%)"
      FROM analytics.latest_station_hour h JOIN sources s USING(station_id)
      WHERE h.station_id IN (${station:sqlstring})
      GROUP BY s.station_name,h.country_code,s.provider ORDER BY h.country_code,s.station_name'''
    p = panel(12, 'Độ phủ toàn bộ lô lịch sử · không phụ thuộc bộ lọc thời gian', 'table', 0, 33, 24, 8, quality,
              description='Giờ hợp lệ là số dòng Gold có PM2.5 và ERA5 đạt quy tắc dự án. Giờ thiếu gồm cả đợt bị loại do không đạt ngưỡng độ phủ; không đồng nghĩa toàn bộ là cảm biến không đo. Độ đầy đủ không chứng minh độ chính xác cảm biến.')
    p['options'] = {'showHeader': True, 'cellHeight': 'md', 'footer': {'show': False}}
    panels.append(p)
    p = panel(13, 'Nguồn dữ liệu & cách đọc', 'text', 0, 41, 24, 5)
    p['options'] = {'mode': 'markdown', 'content':
       f'**Phiên bản dữ liệu:** {created:%d/%m/%Y %H:%M} UTC. Các biểu đồ hiển thị lô Gold nạp gần nhất, không phải cập nhật trực tiếp.  \n'
       '**PM2.5:** OpenAQ — CMT8: AirGradient / Thomas Versteeg (CC BY 4.0); OceanPark: AirGradient / srgillo (CC BY 4.0); Prabadang: Air4Thai. '
       'Hai trạm AirGradient chưa được đối chứng hiệu chuẩn trong dự án.  \n'
       '**Khí tượng:** ERA5 qua Open-Meteo (tái phân tích hồi cứu). **Điểm nóng:** NASA FIRMS NOAA-20/21. '
       'Điểm nóng có thể là cùng khu vực được nhiều vệ tinh phát hiện; ảnh hưởng mây và thời điểm bay qua. '
       'Ba trạm không đại diện toàn khu vực.  \n'
       '[OpenAQ](https://openaq.org/) · [Open-Meteo](https://open-meteo.com/) · [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/)'}
    panels.append(p)
    station_query = SOURCE + '''SELECT DISTINCT s.station_name || ' · ' || h.country_code AS __text,h.station_id AS __value
       FROM analytics.latest_station_hour h JOIN sources s USING(station_id) ORDER BY 1'''
    return {'uid': UID, 'title': 'PTDLL · PM2.5 & điểm nóng vệ tinh', 'tags': ['ptdll-managed', 'lịch sử', 'PM2.5'],
        'schemaVersion': 41, 'version': 0, 'timezone': 'utc', 'editable': True, 'graphTooltip': 1,
        'refresh': '', 'time': {'from': start.isoformat(), 'to': end.isoformat()}, 'panels': panels,
        'templating': {'list': [
            {'name': 'station', 'label': 'Trạm', 'type': 'query', 'datasource': DS, 'query': station_query,
             'definition': station_query, 'refresh': 1, 'multi': True, 'includeAll': True,
             'current': {'text': 'All', 'value': '$__all'}, 'options': [], 'sort': 1},
            {'name': 'radius', 'label': 'Bán kính (km)', 'type': 'custom', 'query': '25,50,100', 'multi': False,
             'includeAll': False, 'current': {'text': '100', 'value': '100'},
             'options': [{'text': str(r), 'value': str(r), 'selected': r == 100} for r in (25,50,100)]}]}}


def session():
    env = dotenv_values(ROOT / '.env')
    client = requests.Session()
    client.auth = (env['GRAFANA_ADMIN_USER'], env['GRAFANA_ADMIN_PASSWORD'])
    return client, f'http://127.0.0.1:{env.get("GRAFANA_PORT", "3000")}', env


def expand_sql(sql, stations, start_ms, end_ms, radius='100'):
    values = ','.join("'" + station.replace("'", "''") + "'" for station in stations)
    return (sql.replace('${station:sqlstring}', values).replace('${radius:sqlstring}', "'"+radius+"'")
            .replace('${__from}', str(start_ms)).replace('${__to}', str(end_ms)))


def verify(client, url, dashboard, stations, start, end):
    start_ms, end_ms = int(start.timestamp()*1000), int(end.timestamp()*1000)
    results = []
    for p in dashboard['panels']:
        if not p.get('targets'):
            continue
        target = copy.deepcopy(p['targets'][0])
        target['rawSql'] = expand_sql(target['rawSql'], stations, start_ms, end_ms)
        target.update(intervalMs=3600000, maxDataPoints=2000)
        response = client.post(url+'/api/ds/query', json={'from': str(start_ms), 'to': str(end_ms), 'queries': [target]}, timeout=45)
        response.raise_for_status()
        item = response.json()['results']['A']
        if item.get('error') or item.get('status', 200) >= 400:
            raise ValueError(f'panel_query_failed_{p["id"]}')
        frames = item.get('frames', [])
        count = sum(len(frame.get('data', {}).get('values', [[]])[0]) for frame in frames)
        if not frames or not count:
            raise ValueError(f'panel_empty_{p["id"]}')
        results.append({'panel_id': p['id'], 'frames': len(frames), 'rows': count})
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--inspect', action='store_true')
    args = parser.parse_args()
    client, url, env = session()
    health = client.get(url+'/api/health', timeout=15)
    health.raise_for_status()
    print('GRAFANA', health.json().get('version'), health.json().get('database'), flush=True)
    datasource = client.get(url+'/api/datasources/uid/'+DS['uid'],timeout=15)
    datasource.raise_for_status()
    DS['type'] = datasource.json()['type']
    print('DATASOURCE', DS['uid'], DS['type'], flush=True)
    if args.inspect:
        response = client.get(url+'/api/search', timeout=15)
        response.raise_for_status()
        print(json.dumps([{'uid': d['uid'], 'title': d['title']} for d in response.json()], ensure_ascii=False))
        return
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT','55432'), user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], dbname=env['POSTGRES_DB'], connect_timeout=10) as conn:
        start, last = conn.execute('SELECT min(observed_at),max(observed_at) FROM analytics.latest_station_hour').fetchone()
        created = conn.execute('SELECT created_at FROM analytics.gold_run ORDER BY created_at DESC,run_id DESC LIMIT 1').fetchone()[0]
        stations = [r[0] for r in conn.execute('SELECT DISTINCT station_id FROM analytics.latest_station_hour ORDER BY station_id').fetchall()]
        subset_start = conn.execute('SELECT min(observed_at) FROM analytics.latest_station_hour WHERE station_id=%s', (stations[0],)).fetchone()[0] if stations else None
    if not stations:
        raise ValueError('no_gold_data')
    end = last+timedelta(hours=1)
    dashboard = build_dashboard(start,end,created)
    checks = verify(client,url,dashboard,stations,start,end)
    subset_checks = verify(client,url,dashboard,[stations[0]],subset_start,subset_start+timedelta(days=1))
    existing = client.get(url+f'/api/dashboards/uid/{UID}', timeout=15)
    if existing.status_code == 200:
        previous = existing.json()
        if 'ptdll-managed' not in previous['dashboard'].get('tags', []):
            raise ValueError('existing_dashboard_not_owned_by_project')
        folder = ROOT/'backups/grafana'
        folder.mkdir(parents=True, exist_ok=True)
        (folder/f'{UID}-v{previous["dashboard"]["version"]}.json').write_text(json.dumps(previous,ensure_ascii=False,indent=2),encoding='utf-8')
        dashboard['id'] = previous['dashboard']['id']
        dashboard['version'] = previous['dashboard']['version']
        dashboard['links'] = previous['dashboard'].get('links', [])
    elif existing.status_code != 404:
        existing.raise_for_status()
    response = client.post(url+'/api/dashboards/db', json={'dashboard': dashboard, 'overwrite': False,
                             'message': 'PTDLL: historical Gold dashboard, verified SQL queries'}, timeout=30)
    response.raise_for_status()
    published = client.get(url+f'/api/dashboards/uid/{UID}',timeout=15)
    published.raise_for_status()
    saved = published.json()['dashboard']
    if len(saved['panels']) != len(dashboard['panels']):
        raise ValueError('published_dashboard_panel_mismatch')
    output = ROOT/'dashboards'
    output.mkdir(exist_ok=True)
    (output/'ptdll-history.json').write_text(json.dumps(saved,ensure_ascii=False,indent=2),encoding='utf-8')
    report = {'url': url+response.json()['url'], 'uid': UID, 'version': saved['version'],
              'panels': len(saved['panels']), 'query_checks': checks, 'single_station_one_day_checks': subset_checks,
              'single_station_check': {'station_id': stations[0], 'from_utc': subset_start.isoformat()},
              'default_from_utc': start.isoformat(), 'default_to_utc': end.isoformat()}
    (output/'verification.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report,indent=2),flush=True)


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    try:
        main()
    except Exception as error:
        print(f'FAIL Grafana: {type(error).__name__}: {error}' if isinstance(error,ValueError) else f'FAIL Grafana: {type(error).__name__}')
        raise SystemExit(1)
