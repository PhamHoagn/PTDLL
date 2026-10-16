"""HTTPS downloads with a wall-clock deadline; URLs stay off the process command line."""
import json
import subprocess
import time
from urllib.parse import urlsplit


def download(url, seconds=60, attempts=2, headers=None):
    if urlsplit(url).scheme != 'https':
        raise ValueError('https_required')
    lines = ['url = ' + json.dumps(url)]
    for name, value in (headers or {}).items():
        if any(char in name + value for char in '\r\n'):
            raise ValueError('invalid_http_header')
        lines.append('header = ' + json.dumps(name + ': ' + value))
    config = ('\n'.join(lines) + '\n').encode('utf-8')
    for attempt in range(attempts):
        try:
            result = subprocess.run(['curl.exe', '--config', '-', '--max-time', str(seconds),
                                     '--connect-timeout', '10', '--fail', '--silent', '--show-error'],
                                    input=config, capture_output=True, timeout=seconds + 10, check=False)
            if result.returncode == 0:
                return result.stdout
        except subprocess.TimeoutExpired:
            pass
        if attempt + 1 < attempts:
            time.sleep(2)
    # curl stderr can contain the URL, and the URL can contain the FIRMS key.
    raise TimeoutError('bounded_https_download_failed')
