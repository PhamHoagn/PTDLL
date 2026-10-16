"""One-time audit closure of the two downloads interrupted on 2026-10-16."""
import hashlib
import json
import re
from datetime import datetime, timezone

import psycopg
from dotenv import dotenv_values

from ingest import ROOT, csv_count
from storage_admin import client

IDS = ('8179bd89-6077-4f03-af44-9a61950777d7', '035a7624-d829-40f8-b8c6-2871baa7ea20')


def main():
    env = dotenv_values(ROOT / '.env')
    s3 = client()
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], connect_timeout=10) as conn:
        for batch_id in IDS:
            row = conn.execute('SELECT source,started_at,status FROM ingestion_batch WHERE batch_id=%s', (batch_id,)).fetchone()
            if not row or row[2] != 'running':
                continue
            folders = list((ROOT / 'data/bronze').rglob(batch_id))
            if len(folders) != 1 or (folders[0] / 'manifest.json').exists():
                raise ValueError('unexpected_interrupted_batch_state')
            folder = folders[0]
            prefix = folder.relative_to(ROOT / 'data/bronze').as_posix()
            files = []
            for path in sorted(folder.iterdir()):
                body = path.read_bytes()
                key = prefix + '/' + path.name
                if s3.get_object(Bucket='bronze', Key=key)['Body'].read() != body:
                    raise ValueError('interrupted_file_s3_mismatch')
                params = {}
                match = re.fullmatch(r'(VIIRS_NOAA(?:20|21)_NRT)-(\d{4}-\d{2}-\d{2})\.csv', path.name)
                if match:
                    params = {'sensor': match[1], 'bbox': '90,-12,142,29', 'days': 1, 'start_date': match[2]}
                files.append({'name': path.name, 's3_key': key, 'bytes': len(body),
                              'records': csv_count(body) if match else 0, 'sha256': hashlib.sha256(body).hexdigest(),
                              'params': params, 'endpoint': 'recovered_verified_local_and_s3_payload',
                              'ingested_at': datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()})
            status = 'partial' if files else 'failed'
            manifest = {'batch_id': batch_id, 'source': row[0], 'started_at': row[1].isoformat(),
                        'finished_at': datetime.now(timezone.utc).isoformat(), 'status': status,
                        'is_synthetic': False, 'options': {'purpose': 'interrupted_download_audit'},
                        'files': files, 'errors': [{'task': 'download', 'type': 'InterruptedAfterStall', 'http_status': None}],
                        'recovery_note': 'Payload hashes checked against S3; timestamps recovered from local file mtime'}
            body = json.dumps(manifest, indent=2).encode('utf-8')
            s3.put_object(Bucket='bronze', Key=prefix + '/manifest.json', Body=body)
            (folder / 'manifest.json').write_bytes(body)
            conn.execute("UPDATE ingestion_batch SET status=%s,finished_at=now(),error_count=1,record_count=%s,source_uri=%s WHERE batch_id=%s AND status='running'",
                         (status, sum(item['records'] for item in files), 's3://bronze/' + prefix, batch_id))
            print(f'CLOSED {batch_id}: {status}, verified files={len(files)}')


if __name__ == '__main__':
    main()
