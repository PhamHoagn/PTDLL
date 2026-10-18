"""Chạy tuần tự một đợt lịch sử đã khảo sát, ghim nguồn của từng bước."""
import argparse
import json
import subprocess
import sys
import uuid

from ingest import ROOT


def stage(script, *args):
    print('STAGE', script, flush=True)
    result = subprocess.run([sys.executable, str(ROOT/script), *args], cwd=ROOT,
                            capture_output=True, timeout=1800)
    if result.returncode:
        # Tool scripts print only sanitized diagnostics to stdout; do not echo stderr/URLs.
        print(result.stdout.decode('utf-8', errors='replace')[-1500:], flush=True)
        raise RuntimeError('stage_failed:' + script)


def matching_report(pattern, predicate):
    matches = []
    for path in ROOT.glob(pattern):
        data = json.loads(path.read_text(encoding='utf-8'))
        if predicate(data):
            matches.append((path, data))
    if not matches:
        raise ValueError('required_history_stage_missing')
    return max(matches, key=lambda pair: pair[0].stat().st_mtime)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--history-run', type=uuid.UUID, required=True)
    parser.add_argument('--context-ready', action='store_true')
    args = parser.parse_args()
    history = str(args.history_run)
    if not args.context_ready:
        stage('collect_month_context.py', '--history-run', history)
    _, fire = matching_report('data/bronze/NASA_FIRMS/**/manifest.json',
        lambda d: d['status'] == 'succeeded' and d['options'].get('history_run') == history)
    stage('silver.py')
    stage('prepare_month_window.py', '--history-run', history)
    _, quality = matching_report('data/quality/*/report.json', lambda d: d.get('history_run') == history)
    stage('build_gold.py', '--quality-run', quality['run_id'], '--fire-batch', fire['batch_id'])
    _, gold = matching_report('data/gold/*/report.json', lambda d: d.get('quality_run') == quality['run_id'])
    print(json.dumps({'history_run': history, 'gold_run': gold['run_id'], 'rows': gold['rows'],
                      'stations': gold['stations'], 'complete_rows': gold['rows_with_history_and_target']}, indent=2), flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('FAIL history pipeline:', type(error).__name__, flush=True)
        raise SystemExit(1)
