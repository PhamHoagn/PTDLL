from datetime import datetime, timezone, timedelta
import json

import pytest

from monitor_system import inspect_backups, overall, render_html, result, run_check, utc

NOW = datetime(2026, 10, 16, 18, tzinfo=timezone.utc)


def backup(root, name='system-one', age=1, status='complete', restore='passed'):
    folder = root / 'backups' / name
    folder.mkdir(parents=True)
    (folder / 'manifest.json').write_text(json.dumps({'format_version': 1, 'created_at': (NOW - timedelta(hours=age)).isoformat(), 'status': status}))
    if restore:
        (folder / 'restore-check-one.json').write_text(json.dumps({'status': restore, 'finished_at': (NOW - timedelta(minutes=10)).isoformat()}))
    return folder


def test_exception_redacted_and_next_check_runs():
    def broken():
        raise RuntimeError('password=secret-example')
    checks = [run_check('one', broken), run_check('two', lambda: result('PASS', 'ok'))]
    assert overall(checks) == 'FAIL'
    assert checks[1]['status'] == 'PASS'
    assert 'secret-example' not in json.dumps(checks)


def test_backup_current_passes(tmp_path):
    backup(tmp_path)
    assert inspect_backups(tmp_path, NOW, 48)['status'] == 'PASS'


@pytest.mark.parametrize('kwargs', [{'age': 60}, {'restore': None}, {'restore': 'failed'}, {'age': -1}])
def test_backup_attention(tmp_path, kwargs):
    backup(tmp_path, **kwargs)
    assert inspect_backups(tmp_path, NOW, 48)['status'] == 'WARN'


def test_incomplete_not_hidden_by_success(tmp_path):
    backup(tmp_path)
    backup(tmp_path, name='system-two', status='incomplete')
    item = inspect_backups(tmp_path, NOW, 48)
    assert item['status'] == 'WARN'
    assert item['details']['unresolved_folders'] == ['system-two']


def test_new_failure_not_hidden_by_old_success(tmp_path):
    folder = backup(tmp_path)
    (folder / 'restore-check-two.json').write_text(json.dumps({'status': 'failed', 'finished_at': NOW.isoformat()}))
    assert inspect_backups(tmp_path, NOW, 48)['details']['latest_restore_status'] == 'failed'


def test_absent_or_corrupt_backup(tmp_path):
    assert inspect_backups(tmp_path, NOW, 48)['status'] == 'WARN'
    folder = backup(tmp_path)
    (folder / 'manifest.json').write_text('bad json')
    assert inspect_backups(tmp_path, NOW, 48)['status'] == 'WARN'


def test_html_escapes_data():
    item = {'name': '<script>', **result('WARN', '<img>', text='<svg>')}
    page = render_html({'status': 'WARN', 'created_at': NOW.isoformat(), 'checks': [item]})
    assert '<script>' not in page and '<img>' not in page and '<svg>' not in page
    assert '&lt;script&gt;' in page
    assert overall([item]) == 'WARN'


def test_naive_timestamp_rejected():
    with pytest.raises(ValueError):
        utc('2026-10-16T00:00:00')
