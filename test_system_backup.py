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


def test_wildfire_local_artifacts_are_backed_up_and_restored_in_isolation(tmp_path):
    source_root = tmp_path / 'source'
    source_files = {
        'wildfire_risk/gold/manifest.json': b'gold snapshot',
        'wildfire_risk_models/model/report.json': b'model report',
        'wildfire_refresh/refresh/run.json': b'refresh state',
    }
    for relative, content in source_files.items():
        path = source_root / 'data' / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    backup_root = tmp_path / 'backup'
    backup_root.mkdir()
    inventory = backup.snapshot_local_wildfire(backup_root, source_root=source_root)
    assert inventory['file_count'] == len(source_files)
    assert inventory['bytes'] == sum(map(len, source_files.values()))
    assert backup.verify_local_wildfire_restore(backup_root, inventory) == {
        'status': 'passed', 'roots': 3, 'files': 3, 'bytes': sum(map(len, source_files.values())),
        'production_artifacts_modified': False,
    }
    assert all((source_root / 'data' / relative).read_bytes() == content
               for relative, content in source_files.items())


def test_wildfire_local_restore_rejects_tampered_backup(tmp_path):
    source_root = tmp_path / 'source'
    artifact = source_root / 'data' / 'wildfire_risk' / 'gold' / 'manifest.json'
    artifact.parent.mkdir(parents=True)
    artifact.write_bytes(b'gold snapshot')
    backup_root = tmp_path / 'backup'
    backup_root.mkdir()
    inventory = backup.snapshot_local_wildfire(backup_root, source_root=source_root)
    backed_up = backup_root / 'wildfire-local' / 'wildfire_risk' / 'gold' / 'manifest.json'
    backed_up.write_bytes(b'tampered')
    with pytest.raises(ValueError, match='inventory_mismatch'):
        backup.verify_local_wildfire_restore(backup_root, inventory)
