import hashlib
import json

import pytest

import collect_gold_sources as sources


def test_availability_schema():
    assert sources.availability_rows(b'data_id,min_date,max_date\nVIIRS_NOAA20_NRT,2026-10-01,2026-10-10\n')['VIIRS_NOAA20_NRT']['min_date'] == '2026-10-01'
    with pytest.raises(ValueError):
        sources.availability_rows(b'error\ninvalid key\n')


def test_resume_checks_request_and_checksum(tmp_path, monkeypatch):
    monkeypatch.setattr(sources, 'ROOT', tmp_path)
    folder = tmp_path / 'data/bronze/NASA_FIRMS/run'
    folder.mkdir(parents=True)
    body = b'original response'
    params = {'sensor': 'VIIRS_NOAA20_NRT', 'start_date': '2026-10-07', 'days': 1, 'bbox': sources.BBOX}
    (folder / 'data.csv').write_bytes(body)
    manifest = {'batch_id': 'previous', 'status': 'partial', 'options': {'purpose': 'historical_gold'},
                'files': [{'name': 'data.csv', 'params': params, 'sha256': hashlib.sha256(body).hexdigest(),
                           'ingested_at': '2026-10-16T00:00:00Z'}]}
    (folder / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
    assert sources.verified_cached_response(params) == (body, 'previous', '2026-10-16T00:00:00Z')
    assert sources.verified_cached_response({**params, 'start_date': '2026-10-08'}) is None
    (folder / 'data.csv').write_bytes(b'changed')
    with pytest.raises(ValueError, match='checksum'):
        sources.verified_cached_response(params)
