"""Kiểm tra chỉ đọc hạ tầng; ghi báo cáo vận hành JSON/HTML bằng tiếng Việt."""
import argparse
from datetime import datetime, timezone
import hashlib
import html
import json
from pathlib import Path
import shutil
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parent
LABELS = {'PASS': 'Đạt', 'WARN': 'Cần chú ý', 'FAIL': 'Lỗi'}


def utc(value):
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('timezone_required')
    return result.astimezone(timezone.utc)


def result(status, message, **details):
    return {'status': status, 'message': message, 'details': details}


def run_check(name, action):
    start = time.monotonic()
    try:
        item = action()
        if item['status'] not in LABELS:
            raise ValueError('invalid_status')
    except Exception:
        # Never serialize exception messages, HTTP bodies, connection strings or env values.
        item = result('FAIL', 'Không hoàn thành kiểm tra. Xem dịch vụ/cấu hình tương ứng; báo cáo không ghi nội dung lỗi có thể chứa bí mật.')
    return {'name': name, **item, 'duration_seconds': round(time.monotonic() - start, 3)}


def overall(checks):
    return 'FAIL' if any(c['status'] == 'FAIL' for c in checks) else (
        'WARN' if any(c['status'] == 'WARN' for c in checks) else 'PASS')


def inspect_backups(root, now, max_age_hours):
    folders = sorted((root / 'backups').glob('system-*'))
    complete, issues = [], []
    for folder in folders:
        if not folder.is_dir():
            continue
        try:
            manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
            created = utc(manifest['created_at'])
            if manifest.get('status') != 'complete' or manifest.get('format_version') != 1:
                raise ValueError('incomplete')
            complete.append((created, folder))
        except (OSError, ValueError, KeyError, TypeError):
            issues.append(folder.name)
    if not complete:
        return result('WARN', 'Chưa tìm thấy bản sao lưu hoàn tất có manifest hợp lệ.', unresolved_folders=issues)
    created, folder = max(complete, key=lambda entry: (entry[0], entry[1].name))
    checks, invalid_checks = [], 0
    for path in folder.glob('restore-check-*.json'):
        try:
            check = json.loads(path.read_text(encoding='utf-8'))
            finished = utc(check['finished_at'])
            if finished < created or finished > now or check.get('status') not in ('passed', 'failed'):
                raise ValueError('invalid_restore_check')
            checks.append((finished, path.name, check['status']))
        except (OSError, ValueError, KeyError, TypeError):
            invalid_checks += 1
    latest = max(checks, default=None)
    age = (now - created).total_seconds() / 3600
    okay = 0 <= age <= max_age_hours and latest is not None and latest[2] == 'passed' and not issues and not invalid_checks
    return result('PASS' if okay else 'WARN',
                  'Chỉ đọc lịch sử sao lưu/phục hồi đã ghi; không chạy lại phục hồi hoặc kiểm tra checksum toàn bộ backup.',
                  folder=str(folder), age_hours=round(age, 2), max_age_hours=max_age_hours,
                  latest_restore_check=latest[1] if latest else None,
                  latest_restore_status=latest[2] if latest else 'missing',
                  unresolved_folders=issues, invalid_restore_reports=invalid_checks,
                  protection='Bản sao lưu trên cùng ổ đĩa; chưa bảo vệ trước hỏng/mất ổ D.')


def check_database(root, env):
    import psycopg
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         dbname=env['POSTGRES_DB'], user=env['POSTGRES_USER'],
                         password=env['POSTGRES_PASSWORD'], connect_timeout=5,
                         options='-c default_transaction_read_only=on -c statement_timeout=10000') as conn:
        record = conn.execute('SELECT run_id,row_count,parquet_sha256 FROM analytics.gold_run ORDER BY created_at DESC,run_id DESC LIMIT 1').fetchone()
        if not record:
            return result('FAIL', 'Chưa có Gold được xuất bản.')
        run_id, expected, digest = record
        count, lo, hi, targets, complete, retrospective = conn.execute('''
            SELECT count(*),min(observed_at),max(observed_at),count(target_pm25_3h),
              count(*) FILTER (WHERE complete_model_row),bool_and(retrospective_only AND NOT is_synthetic)
            FROM analytics.latest_station_hour''').fetchone()
        stations = conn.execute('SELECT station_id,count(*) FROM analytics.latest_station_hour GROUP BY station_id ORDER BY station_id').fetchall()
    artifact = root / 'data/gold' / str(uuid.UUID(str(run_id))) / 'station_hour_features.parquet'
    hasher = hashlib.sha256()
    with artifact.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            hasher.update(chunk)
    okay = count == expected and count > 0 and retrospective is True and hasher.hexdigest() == digest
    return result('PASS' if okay else 'FAIL',
                  'Đối chiếu số dòng SQL và SHA-256 Parquet local với metadata Gold. Dữ liệu hồi cứu không bị đánh dấu quá hạn theo ngày hiện tại.',
                  gold_run=str(run_id), rows=count, expected_rows=expected, targets=targets,
                  complete_rows=complete, first_observation=str(lo), last_observation=str(hi),
                  station_rows=dict(stations), retrospective_only=retrospective,
                  parquet_sha256_matches=hasher.hexdigest() == digest,
                  scope='Không đối chiếu lại từng payload SQL, không kiểm tra toàn bộ object S3.')


def check_s3(env):
    import boto3
    from botocore.config import Config
    client = boto3.client('s3', endpoint_url=f"http://127.0.0.1:{int(env.get('MINIO_API_PORT', '9000'))}",
                          aws_access_key_id=env['MINIO_ROOT_USER'], aws_secret_access_key=env['MINIO_ROOT_PASSWORD'],
                          region_name='us-east-1', config=Config(connect_timeout=5, read_timeout=10,
                          retries={'total_max_attempts': 1}, s3={'addressing_style': 'path'}))
    try:
        present = {b['Name'] for b in client.list_buckets()['Buckets']}
    finally:
        client.close()
    required = {'bronze', 'silver', 'gold', 'mlflow'}
    return result('PASS' if required <= present else 'FAIL', 'Kiểm tra xác thực S3 và bốn bucket bắt buộc.',
                  missing_buckets=sorted(required - present))


def http_json(session, base, path, **kwargs):
    response = session.get(base + path, timeout=(5, 10), allow_redirects=False, **kwargs)
    if response.status_code != 200:
        raise ValueError('http_not_ok')
    return response.json()


def check_grafana(env):
    import requests
    base = f"http://127.0.0.1:{int(env.get('GRAFANA_PORT', '3000'))}"
    with requests.Session() as session:
        session.trust_env = False
        session.auth = (env['GRAFANA_ADMIN_USER'], env['GRAFANA_ADMIN_PASSWORD'])
        health = http_json(session, base, '/api/health')
        dashboards = []
        for uid in ('ptdll-history-v1', 'ptdll-evaluation-v1'):
            dashboard = http_json(session, base, '/api/dashboards/uid/' + uid)['dashboard']
            dashboards.append({'uid': uid, 'version': dashboard['version'], 'panels': len(dashboard.get('panels', []))})
    okay = health.get('database') == 'ok' and all(d['panels'] > 0 for d in dashboards)
    return result('PASS' if okay else 'FAIL', 'Grafana và hai dashboard truy cập được qua API; chưa kiểm chứng hiển thị hoặc chạy lại mọi truy vấn panel.', dashboards=dashboards)


def check_mlflow(env):
    import requests
    with requests.Session() as session:
        session.trust_env = False
        data = http_json(session, f"http://127.0.0.1:{int(env.get('MLFLOW_PORT', '5000'))}",
                         '/api/2.0/mlflow/experiments/search', params={'max_results': 1})
    return result('PASS' if data.get('experiments') else 'WARN', 'MLflow tracking API trả lời truy vấn thí nghiệm; không huấn luyện hoặc kiểm tra lại model artifact.')


def check_disk(root, minimum_gib):
    usage = shutil.disk_usage(root)
    free = usage.free / 1024 ** 3
    return result('PASS' if free >= minimum_gib else 'WARN', 'Dung lượng trống trên ổ chứa dự án.',
                  free_gib=round(free, 2), total_gib=round(usage.total / 1024 ** 3, 2), minimum_free_gib=minimum_gib)


def render_html(report):
    cards = ''.join('<section><h2>' + html.escape(item['name']) + ' — ' + LABELS[item['status']] + '</h2><p>' +
                    html.escape(item['message']) + '</p><pre>' + html.escape(json.dumps(item['details'], ensure_ascii=False, indent=2)) + '</pre></section>'
                    for item in report['checks'])
    return '<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">' + \
        '<title>Trạng thái vận hành PTDLL</title><style>body{font:16px system-ui;max-width:1000px;margin:32px auto;padding:0 20px;background:#f4f6f8;color:#172b4d}section{background:white;padding:20px;margin:16px 0;border:1px solid #ccd5df;border-radius:8px}pre{white-space:pre-wrap;overflow-wrap:anywhere}h2{font-size:20px}</style>' + \
        '<h1>Trạng thái vận hành PTDLL: ' + LABELS[report['status']] + '</h1><p>Thời điểm UTC: ' + html.escape(report['created_at']) + \
        '</p><p>Ảnh chụp trạng thái tại lúc chạy, không tự cập nhật. Không phải dự báo PM2.5 trực tiếp. Các trường chi tiết giữ tên kỹ thuật để đối chiếu JSON.</p>' + cards + '</html>'


def main(argv=None):
    from dotenv import dotenv_values
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backup-max-age-hours', type=float, default=48)
    parser.add_argument('--min-free-gib', type=float, default=5)
    args = parser.parse_args(argv)
    import math
    if not all(math.isfinite(v) and v > 0 for v in (args.backup_max_age_hours, args.min_free_gib)):
        parser.error('Các ngưỡng phải là số hữu hạn lớn hơn 0.')
    env = dotenv_values(ROOT / '.env')
    now = datetime.now(timezone.utc)
    actions = [('PostgreSQL và Gold', lambda: check_database(ROOT, env)), ('Kho S3', lambda: check_s3(env)),
               ('Grafana', lambda: check_grafana(env)), ('MLflow', lambda: check_mlflow(env)),
               ('Lịch sử sao lưu', lambda: inspect_backups(ROOT, now, args.backup_max_age_hours)),
               ('Dung lượng ổ đĩa', lambda: check_disk(ROOT, args.min_free_gib))]
    checks = []
    for name, action in actions:
        item = run_check(name, action)
        checks.append(item)
        print(f"{item['status']} {name}: {item['message']}", flush=True)
    report = {'format_version': 1, 'created_at': now.isoformat(), 'finished_at': datetime.now(timezone.utc).isoformat(),
              'status': overall(checks), 'checks': checks}
    folder = ROOT / 'data/operations' / (now.strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8])
    folder.mkdir(parents=True, exist_ok=False)
    (folder / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    (folder / 'report.html').write_text(render_html(report), encoding='utf-8')
    print('Báo cáo:', folder / 'report.html', flush=True)
    return {'PASS': 0, 'FAIL': 1, 'WARN': 2}[report['status']]


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    raise SystemExit(main())
