"""Back up S3 and verify persisted objects without exposing credentials."""
import argparse
import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent


def client():
    env = dotenv_values(ROOT / '.env')
    return boto3.client('s3', endpoint_url=f"http://127.0.0.1:{env.get('MINIO_API_PORT', '9000')}",
                        aws_access_key_id=env['MINIO_ROOT_USER'],
                        aws_secret_access_key=env['MINIO_ROOT_PASSWORD'], region_name='us-east-1',
                        config=Config(connect_timeout=10, read_timeout=30,
                                      s3={'addressing_style': 'path'}, retries={'max_attempts': 2}))


def snapshot():
    s3 = client()
    dest = ROOT / 'backups' / ('s3-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
    dest.mkdir(parents=True, exist_ok=False)
    manifest = {'buckets': [], 'objects': []}
    for bucket in s3.list_buckets()['Buckets']:
        name = bucket['Name']
        manifest['buckets'].append(name)
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=name):
            for item in page.get('Contents', []):
                response = s3.get_object(Bucket=name, Key=item['Key'])
                body = response['Body'].read()
                filename = f"object-{len(manifest['objects']):06d}.bin"
                (dest / filename).write_bytes(body)
                manifest['objects'].append({'bucket': name, 'key': item['Key'], 'file': filename,
                                             'sha256': hashlib.sha256(body).hexdigest(),
                                             'content_type': response.get('ContentType', 'application/octet-stream'),
                                             'metadata': response.get('Metadata', {})})
    (dest / 'manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    print(f"BACKUP {dest} buckets={len(manifest['buckets'])} objects={len(manifest['objects'])}")
    return dest


def restore(folder):
    folder = Path(folder)
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    s3 = client()
    existing = {b['Name'] for b in s3.list_buckets()['Buckets']}
    for bucket in manifest['buckets']:
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
    for obj in manifest['objects']:
        body = (folder / obj['file']).read_bytes()
        assert hashlib.sha256(body).hexdigest() == obj['sha256']
        s3.put_object(Bucket=obj['bucket'], Key=obj['key'], Body=body,
                      ContentType=obj['content_type'], Metadata=obj['metadata'])
        actual = s3.get_object(Bucket=obj['bucket'], Key=obj['key'])['Body'].read()
        assert actual == body
    print(f"RESTORE verified objects={len(manifest['objects'])}")


def probe(write):
    state = ROOT / 'backups' / 's3-persistence-probe.json'
    s3 = client()
    if write:
        payload = str(uuid.uuid4()).encode()
        key = '_checks/persistence-' + str(uuid.uuid4()) + '.txt'
        s3.put_object(Bucket='bronze', Key=key, Body=payload)
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_text(json.dumps({'key': key, 'payload': payload.decode()}), encoding='utf-8')
    info = json.loads(state.read_text(encoding='utf-8'))
    actual = s3.get_object(Bucket='bronze', Key=info['key'])['Body'].read()
    assert actual == info['payload'].encode()
    print('PASS S3 persistence marker and payload')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['snapshot', 'restore', 'write-probe', 'verify-probe'])
    parser.add_argument('--folder')
    args = parser.parse_args()
    try:
        if args.action == 'snapshot':
            snapshot()
        elif args.action == 'restore':
            restore(args.folder)
        else:
            probe(args.action == 'write-probe')
    except Exception as error:
        print(f'FAIL storage: {type(error).__name__}')
        raise SystemExit(1)
