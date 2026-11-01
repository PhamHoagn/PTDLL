"""Sao lưu local và thử phục hồi PostgreSQL trong container cô lập."""
import argparse
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests
from dotenv import dotenv_values

from storage_admin import snapshot as s3_snapshot

ROOT = Path(__file__).resolve().parent
DOCKER = shutil.which('docker') or r'C:\Program Files\Docker\Docker\resources\bin\docker.exe'
LABEL = 'ptdll.restore-drill'
LOCAL_WILDFIRE_DIRS = ('wildfire_risk', 'wildfire_risk_models', 'wildfire_refresh')


def run(args, *, stdin=None, stdout=None, timeout=300):
    result = subprocess.run([DOCKER, *args], input=stdin, stdout=stdout or subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=timeout, cwd=ROOT)
    if result.returncode:
        # Never echo commands, environment or stderr that could contain credentials.
        raise RuntimeError('docker_operation_failed:' + args[0])
    return result.stdout


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def safe_file(folder, relative):
    folder = folder.resolve()
    path = (folder / relative).resolve()
    if not path.is_relative_to(folder) or path == folder:
        raise ValueError('backup_path_outside_folder')
    return path


def verify_files(folder, files):
    for relative, expected in files.items():
        path = safe_file(folder, relative)
        if not path.is_file() or sha(path) != expected:
            raise ValueError('backup_checksum_mismatch')


def reject_symlink_tree(root):
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError('local_artifact_root_invalid')
    root = root.resolve()
    for path in root.rglob('*'):
        if path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ValueError('local_artifact_symlink_rejected')


def snapshot_local_wildfire(folder, source_root=ROOT):
    """Copy local wildfire Gold/model/refresh artifacts into a new backup."""
    folder = Path(folder).resolve()
    source_root = Path(source_root).resolve()
    data_candidate = source_root / 'data'
    if data_candidate.is_symlink():
        raise ValueError('local_artifact_data_root_symlink_rejected')
    source_data = data_candidate.resolve()
    if not source_data.is_relative_to(source_root):
        raise ValueError('local_artifact_data_root_invalid')
    backup_root = Path(folder) / 'wildfire-local'
    roots, files, total_bytes = {}, {}, 0
    for name in LOCAL_WILDFIRE_DIRS:
        source = source_data / name
        if not source.exists():
            continue
        if source.is_symlink() or not source.is_dir() or not source.resolve().is_relative_to(source_data):
            raise ValueError('local_artifact_root_invalid')
        reject_symlink_tree(source)
        destination = backup_root / name
        backup_root.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination, copy_function=shutil.copy2)
        relative_root = str(destination.relative_to(folder)).replace('\\', '/')
        roots[name] = relative_root
        for path in destination.rglob('*'):
            if path.is_file():
                relative = str(path.relative_to(folder)).replace('\\', '/')
                files[relative] = sha(path)
                total_bytes += path.stat().st_size
    return {'roots': roots, 'files': files, 'file_count': len(files),
            'bytes': total_bytes,
            'restore_scope': 'Copy to isolated temporary directory and compare every file SHA-256; no production overwrite.'}


def verify_local_wildfire_restore(folder, inventory):
    """Verify backup files and restore-copy them to a disposable sibling directory."""
    folder = Path(folder).resolve()
    if not isinstance(inventory, dict) or not isinstance(inventory.get('roots'), dict):
        raise ValueError('local_artifact_manifest_invalid')
    files = inventory.get('files')
    if not isinstance(files, dict):
        raise ValueError('local_artifact_manifest_invalid')
    backup_root = (Path(folder) / 'wildfire-local').resolve()
    actual_files = {}
    if backup_root.exists():
        reject_symlink_tree(backup_root)
        actual_files = {str(path.relative_to(folder)).replace('\\', '/'): sha(path)
                        for path in backup_root.rglob('*') if path.is_file()}
    if actual_files != files:
        raise ValueError('local_artifact_backup_inventory_mismatch')
    verify_files(folder, files)

    restored_count = 0
    restored_bytes = 0
    with tempfile.TemporaryDirectory(prefix='.restore-wildfire-', dir=folder) as temp_name:
        restore_root = Path(temp_name)
        for name, relative in inventory['roots'].items():
            if name not in LOCAL_WILDFIRE_DIRS or relative != f'wildfire-local/{name}':
                raise ValueError('local_artifact_root_manifest_invalid')
            source = safe_file(folder, relative)
            if not source.is_dir():
                raise ValueError('local_artifact_backup_root_missing')
            destination = restore_root / name
            shutil.copytree(source, destination, copy_function=shutil.copy2)
            expected = {key[len(relative) + 1:]: digest for key, digest in files.items()
                        if key.startswith(relative + '/')}
            actual = {str(path.relative_to(destination)).replace('\\', '/'): sha(path)
                      for path in destination.rglob('*') if path.is_file()}
            if actual != expected:
                raise ValueError('local_artifact_restored_checksum_mismatch')
            restored_count += len(actual)
            restored_bytes += sum(path.stat().st_size for path in destination.rglob('*') if path.is_file())
    return {'status': 'passed', 'roots': len(inventory['roots']),
            'files': restored_count, 'bytes': restored_bytes,
            'production_artifacts_modified': False}


def container(service):
    result = run(['compose', 'ps', '-q', service]).decode().strip()
    if not result or '\n' in result:
        raise ValueError('service_not_running:' + service)
    return result


def info(cid):
    return json.loads(run(['inspect', cid]))[0]


def quote(value):
    return '"' + value.replace('"', '""') + '"'


def sql(cid, user, database, query, snapshot_id=None):
    prefix = "SET timezone='UTC'; SET datestyle='ISO, YMD'; SET extra_float_digits=3; "
    if snapshot_id:
        # Snapshot IDs are generated by PostgreSQL, never supplied by a CLI argument.
        if not all(c in '0123456789ABCDEFabcdef-' for c in snapshot_id):
            raise ValueError('invalid_snapshot_id')
        prefix += f"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{snapshot_id}'; "
    suffix = '; COMMIT;' if snapshot_id else ';'
    return run(['exec', '-i', cid, 'psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1',
                '-U', user, '-d', database], stdin=(prefix + query + suffix).encode())


def fingerprint(cid, user, database, snapshot_id=None):
    def query(q):
        return sql(cid, user, database, q, snapshot_id)
    # Extension-owned relations/chunks are verified via their logical parent tables.
    names = json.loads(query("""SELECT COALESCE(json_agg(x ORDER BY nspname,relname),'[]') FROM (
      SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE c.relkind IN ('r','p') AND n.nspname NOT LIKE 'pg_%'
        AND n.nspname NOT IN ('information_schema') AND n.nspname NOT LIKE '\\_timescaledb%'
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid='pg_class'::regclass
          AND d.objid=c.oid AND d.deptype='e')
      ) x"""))
    tables = {}
    for item in names:
        name = quote(item['nspname']) + '.' + quote(item['relname'])
        data = query(f'COPY (SELECT row_to_json(t)::text AS row FROM {name} t ORDER BY row_to_json(t)::text COLLATE "C") TO STDOUT WITH (FORMAT CSV)')
        tables[name] = {'rows': int(query(f'SELECT count(*) FROM {name}')),
                        'sha256': hashlib.sha256(data).hexdigest()}
    extensions = json.loads(query("SELECT json_object_agg(extname,extversion) FROM pg_extension"))
    hypertables = []
    if 'timescaledb' in extensions:
        hypertables = json.loads(query("SELECT COALESCE(json_agg(x ORDER BY hypertable_schema,hypertable_name),'[]') FROM (SELECT hypertable_schema,hypertable_name,num_dimensions,num_chunks FROM timescaledb_information.hypertables) x"))
    sequences = {}
    seqs = json.loads(query("SELECT COALESCE(json_agg(x ORDER BY schemaname,sequencename),'[]') FROM (SELECT schemaname,sequencename FROM pg_sequences WHERE schemaname NOT LIKE 'pg_%' AND schemaname NOT LIKE '\\_timescaledb%') x"))
    for item in seqs:
        name = quote(item['schemaname']) + '.' + quote(item['sequencename'])
        sequences[name] = query(f'SELECT last_value,is_called FROM {name}').decode().strip()
    return {'tables': tables, 'extensions': extensions, 'hypertables': hypertables, 'sequences': sequences}


def grafana_sqlite_check(database, restore_file):
    # SQLite backup API creates an independent, openable restored database.
    with sqlite3.connect(database.as_uri() + '?mode=ro', uri=True) as original:
        if original.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
            raise ValueError('grafana_sqlite_corrupt')
        with sqlite3.connect(restore_file) as restored:
            original.backup(restored)
            if restored.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
                raise ValueError('grafana_restore_corrupt')
            tables = [r[0] for r in original.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
            for name in tables:
                q = f'SELECT * FROM {quote(name)}'
                # repr handles heterogeneous SQLite types without coercion; do not log rows/secrets.
                if sorted(map(repr, original.execute(q))) != sorted(map(repr, restored.execute(q))):
                    raise ValueError('grafana_restored_rows_differ')
            dashboards = [r[0] for r in restored.execute('SELECT uid FROM dashboard WHERE is_folder=0 ORDER BY uid')]
    return {'integrity': 'ok', 'tables_equal': len(tables), 'dashboard_uids': dashboards,
            'scope': 'SQLite restore and full row comparison; not isolated Grafana server startup'}


def snapshot():
    env = dotenv_values(ROOT / '.env')
    folder = ROOT / 'backups' / ('system-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:6])
    folder.mkdir(parents=True, exist_ok=False)
    db, grafana = container('db'), container('grafana')
    manifest = {'format_version': 1, 'created_at': datetime.now(timezone.utc).isoformat(),
                'status': 'incomplete', 'postgres_image': info(db)['Image'],
                'grafana_image': info(grafana)['Image'], 'postgres_user': env['POSTGRES_USER'],
                'databases': {}, 'environment_file_included': False, 'contains_sensitive_database_data': True,
                'consistency': 'Per-database exported snapshot; Grafana stopped during copy. No cross-service atomic snapshot.'}
    write_json(folder / 'manifest.json', manifest)
    for name in [env['POSTGRES_DB'], 'mlflow']:
        print('Sao luu PostgreSQL:', name, flush=True)
        with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                             user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'], dbname=name,
                             connect_timeout=10) as conn:
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            snapshot_id = conn.execute('SELECT pg_export_snapshot()').fetchone()[0]
            filename = f'database-{len(manifest["databases"])}.dump'
            with (folder / filename).open('wb') as output:
                run(['exec', db, 'pg_dump', '-U', env['POSTGRES_USER'], '-d', name,
                     '-Fc', '--no-owner', '--no-acl', '--snapshot=' + snapshot_id], stdout=output)
            expected = fingerprint(db, env['POSTGRES_USER'], name, snapshot_id)
        manifest['databases'][name] = {'file': filename, 'expected': expected}
    print('Sao luu Grafana (tam dung ngan)...', flush=True)
    grafana_dir = folder / 'grafana-data'
    grafana_dir.mkdir()
    try:
        run(['stop', '-t', '30', grafana], timeout=60)
        run(['cp', grafana + ':/var/lib/grafana/.', str(grafana_dir)])
    finally:
        run(['start', grafana], timeout=60)
    run(['cp', grafana + ':/etc/grafana', str(folder / 'grafana-config')])
    # Application configuration/code, without copying .env, caches, datasets or logs.
    source = folder / 'project'
    source.mkdir()
    for path in ROOT.iterdir():
        if path.is_file() and path.suffix in {'.py', '.md', '.yaml', '.txt', '.toml'}:
            shutil.copy2(path, source / path.name)
    shutil.copytree(ROOT / 'docker', source / 'docker')
    s3_dir = s3_snapshot()
    manifest['s3_folder'] = str(s3_dir.relative_to(ROOT / 'backups'))
    manifest['s3_manifest_sha256'] = sha(s3_dir / 'manifest.json')
    manifest['local_wildfire_artifacts'] = snapshot_local_wildfire(folder)
    manifest['files'] = {str(p.relative_to(folder)).replace('\\', '/'): sha(p)
                         for p in folder.rglob('*') if p.is_file() and p.name != 'manifest.json'}
    manifest['status'] = 'complete'
    write_json(folder / 'manifest.json', manifest)
    print('BACKUP_SYSTEM', folder, flush=True)
    return folder


def verify_s3(folder, manifest):
    directory = safe_file(folder.parent, manifest['s3_folder'])
    if sha(directory / 'manifest.json') != manifest['s3_manifest_sha256']:
        raise ValueError('s3_manifest_changed')
    data = json.loads((directory / 'manifest.json').read_text(encoding='utf-8'))
    verify_files(directory, {o['file']: o['sha256'] for o in data['objects']})
    return {'buckets': len(data['buckets']), 'objects': len(data['objects']),
            'scope': 'All local snapshot object SHA-256; no S3 restore in this drill'}


def remove_drill(cid, token):
    details = info(cid)
    if details['Config'].get('Labels', {}).get(LABEL) != token or details['HostConfig']['NetworkMode'] != 'none':
        raise ValueError('refusing_to_remove_non_drill_container')
    run(['rm', '-f', cid])


def drill(folder):
    folder = folder.resolve()
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    if manifest.get('format_version') != 1 or manifest.get('status') != 'complete':
        raise ValueError('backup_incomplete_or_unsupported')
    verify_files(folder, manifest['files'])
    result = {'started_at': datetime.now(timezone.utc).isoformat(), 'status': 'running',
              's3': verify_s3(folder, manifest), 'databases': {}}
    if 'local_wildfire_artifacts' in manifest:
        result['local_wildfire_artifacts'] = verify_local_wildfire_restore(
            folder, manifest['local_wildfire_artifacts'])
    token = uuid.uuid4().hex
    cid = None
    try:
        # No production network, bind mounts, published ports or persistent database volume.
        cid = run(['run', '-d', '--pull=never', '--name', 'ptdll-restore-' + token[:12],
                   '--label', LABEL + '=' + token, '--network', 'none',
                   '--tmpfs', '/home/postgres/pgdata/data:rw,size=2g,uid=1000,gid=1000,mode=0700',
                   '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '-e', 'POSTGRES_USER=' + manifest['postgres_user'],
                   '-e', 'POSTGRES_DB=restore_bootstrap', manifest['postgres_image']]).decode().strip()
        for _ in range(60):
            if not info(cid)['State']['Running']:
                raise RuntimeError('isolated_postgres_exited_during_initialization')
            try:
                sql(cid, manifest['postgres_user'], 'restore_bootstrap', 'SELECT 1')
                # entrypoint starts a transient server during init; wait for final postgres PID 1.
                if run(['exec', cid, 'cat', '/proc/1/comm']).strip() == b'postgres':
                    break
            except RuntimeError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError('isolated_postgres_not_ready')
        user = manifest['postgres_user']
        for name, item in manifest['databases'].items():
            print('Thu phuc hoi co lap:', name, flush=True)
            sql(cid, user, 'restore_bootstrap', 'CREATE DATABASE ' + quote(name) + ' TEMPLATE template0')
            has_timescale = 'timescaledb' in item['expected']['extensions']
            if has_timescale:
                sql(cid, user, name, 'CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore()')
            with safe_file(folder, item['file']).open('rb') as stream:
                # subprocess input bytes, never a PowerShell binary text pipeline.
                run(['exec', '-i', cid, 'pg_restore', '-U', user, '-d', name,
                     '--exit-on-error', '--no-owner', '--no-acl'], stdin=stream.read())
            if has_timescale:
                sql(cid, user, name, 'SELECT timescaledb_post_restore()')
            actual = fingerprint(cid, user, name)
            if actual != item['expected']:
                result['mismatch'] = {'database': name, 'actual': actual, 'expected': item['expected']}
                raise ValueError('restored_database_content_differs:' + name)
            result['databases'][name] = {'matched': True, 'tables': len(actual['tables']),
                'rows': sum(t['rows'] for t in actual['tables'].values()),
                'hypertables': actual['hypertables'], 'extensions': actual['extensions']}
        result['grafana'] = grafana_sqlite_check(folder / 'grafana-data/grafana.db',
                                                folder / ('grafana-restore-' + token[:12] + '.db'))
        result['status'] = 'passed'
    except Exception as error:
        result['status'] = 'failed'
        result['error_type'] = type(error).__name__
        raise
    finally:
        if cid:
            remove_drill(cid, token)
            result['temporary_container_removed'] = True
        result['finished_at'] = datetime.now(timezone.utc).isoformat()
        write_json(folder / ('restore-check-' + token[:12] + '.json'), result)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


def health():
    env = dotenv_values(ROOT / '.env')
    for name, port, path in [('Grafana', env.get('GRAFANA_PORT', '3000'), '/api/health'),
                             ('MLflow', env.get('MLFLOW_PORT', '5000'), '/health')]:
        for _ in range(30):
            try:
                response = requests.get(f'http://127.0.0.1:{port}{path}', timeout=3)
                response.raise_for_status()
                break
            except requests.RequestException:
                time.sleep(1)
        else:
            raise RuntimeError('service_not_healthy:' + name)
        print('PASS service:', name, flush=True)


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['snapshot', 'verify', 'snapshot-and-verify'])
    parser.add_argument('--folder', type=Path)
    args = parser.parse_args()
    try:
        if args.action == 'verify' and not args.folder:
            parser.error('verify requires --folder')
        backup_dir = snapshot() if args.action != 'verify' else args.folder
        if args.action != 'snapshot':
            drill(backup_dir)
        health()
    except Exception as error:
        print('FAIL system backup:', type(error).__name__, str(error) if isinstance(error, ValueError) else '')
        raise SystemExit(1)
