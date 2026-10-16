import sqlite3

import pytest

import system_backup as backup


def test_manifest_rejects_changed_backup_before_restore(tmp_path):
    path = tmp_path / 'database.dump'
    path.write_bytes(b'original backup')
    files = {'database.dump': backup.sha(path)}
    backup.verify_files(tmp_path, files)
    path.write_bytes(b'corrupted backup')
    with pytest.raises(ValueError, match='checksum'):
        backup.verify_files(tmp_path, files)


def test_manifest_cannot_escape_backup_directory(tmp_path):
    with pytest.raises(ValueError, match='outside_folder'):
        backup.safe_file(tmp_path, '../other/secret')
    with pytest.raises(ValueError, match='outside_folder'):
        backup.safe_file(tmp_path, str(tmp_path.parent / 'secret'))


def test_cleanup_refuses_production_container(monkeypatch):
    monkeypatch.setattr(backup, 'info', lambda cid: {'Config': {'Labels': {}},
                                                  'HostConfig': {'NetworkMode': 'ptdll_default'}})
    calls = []
    monkeypatch.setattr(backup, 'run', lambda args: calls.append(args))
    with pytest.raises(ValueError, match='non_drill'):
        backup.remove_drill('production', 'test-token')
    assert calls == []


def test_sqlite_restores_dashboard_and_binary_data(tmp_path):
    original = tmp_path / 'original.db'
    restored = tmp_path / 'restored.db'
    with sqlite3.connect(original) as conn:
        conn.executescript("CREATE TABLE dashboard(uid TEXT, is_folder INTEGER); INSERT INTO dashboard VALUES('history',0),('folder',1); CREATE TABLE private_data(value BLOB);")
        conn.execute('INSERT INTO private_data VALUES (?)', (b'\x00\xff',))
    result = backup.grafana_sqlite_check(original, restored)
    assert result['dashboard_uids'] == ['history']
    assert result['tables_equal'] == 2
    with sqlite3.connect(restored) as conn:
        assert conn.execute('SELECT value FROM private_data').fetchone()[0] == b'\x00\xff'
