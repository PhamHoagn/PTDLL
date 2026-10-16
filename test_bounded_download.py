from types import SimpleNamespace

import pytest

import bounded_download


def test_download_hides_url_from_process_arguments(monkeypatch):
    url = 'https://example.test/private-key/data'
    def run(args, **kwargs):
        assert all('private-key' not in part for part in args)
        assert url.encode() in kwargs['input']
        assert kwargs['timeout'] == 70
        assert args[args.index('--max-time') + 1] == '60'
        return SimpleNamespace(returncode=0, stdout=b'payload')
    monkeypatch.setattr(bounded_download.subprocess, 'run', run)
    assert bounded_download.download(url, headers={'X-API-Key': 'private-key'}) == b'payload'


def test_header_newlines_are_rejected():
    with pytest.raises(ValueError, match='invalid_http_header'):
        bounded_download.download('https://example.test', headers={'X-API-Key': 'key\r\ninjected'})


def test_failed_download_does_not_expose_stderr(monkeypatch):
    monkeypatch.setattr(bounded_download.subprocess, 'run',
                        lambda *args, **kwargs: SimpleNamespace(returncode=28, stdout=b'', stderr=b'secret-url'))
    with pytest.raises(TimeoutError, match='bounded_https_download_failed') as error:
        bounded_download.download('https://example.test/private-key', attempts=1)
    assert 'secret' not in str(error.value)
