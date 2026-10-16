"""Verify each archived payload against its local and S3 checksums."""
import hashlib
import json
from pathlib import Path

from storage_admin import client

ROOT = Path(__file__).resolve().parent


def main():
    s3 = client()
    checked = 0
    for path in sorted((ROOT / 'data' / 'bronze').rglob('manifest.json')):
        manifest = json.loads(path.read_text(encoding='utf-8'))
        measurements, locations, weather = 0, 0, 0
        for item in manifest['files']:
            local = (path.parent / item['name']).read_bytes()
            remote = s3.get_object(Bucket='bronze', Key=item['s3_key'])['Body'].read()
            assert hashlib.sha256(local).hexdigest() == item['sha256']
            assert hashlib.sha256(remote).hexdigest() == item['sha256']
            checked += 1
            if item['name'].startswith('locations-page-'):
                locations += item['records']
            elif '-hours-page-' in item['name']:
                measurements += item['records']
            elif manifest['source'] == 'OpenMeteo':
                weather += item['records']
        print(f"PASS {manifest['source']} batch={manifest['batch_id']} files={len(manifest['files'])} "
              f'location_metadata={locations} pm25_hours={measurements} weather_hours={weather}')
    print(f'PASS {checked} raw files match local/S3 SHA256')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'FAIL Bronze verification: {type(error).__name__}')
        raise SystemExit(1)
