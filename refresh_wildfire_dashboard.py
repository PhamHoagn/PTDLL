"""Refresh only the demo dashboard using existing published predictions."""
import json
import sys
from datetime import datetime, timezone

import psycopg

from grafana_dashboard import session, verify
from ingest import ROOT
from wildfire_pipeline import UID, dashboard, dump


def main():
    http, base, env = session()
    http.trust_env = False
    with psycopg.connect(host='127.0.0.1', port=env.get('POSTGRES_PORT', '55432'),
                         user=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
                         dbname=env['POSTGRES_DB'], connect_timeout=10) as conn:
        run_id, report = conn.execute('SELECT run_id,report FROM wildfire.run ORDER BY created_at DESC,run_id DESC LIMIT 1').fetchone()
        first, last = conn.execute('SELECT min(origin_utc),max(target_end_utc) FROM wildfire.prediction WHERE run_id=%s AND selected', (run_id,)).fetchone()
    model_id = report['evaluation']['selection']['selected_by_validation_brier']
    definition = dashboard(str(run_id), first, last, report['step_degrees'], model_id)
    checks = verify(http, base, definition, [], first, last)
    response = http.get(base+'/api/dashboards/uid/'+UID, timeout=15)
    response.raise_for_status()
    previous = response.json()
    if 'ptdll-managed' not in previous['dashboard'].get('tags', []):
        raise ValueError('dashboard_not_managed')
    backup = ROOT/'backups/grafana'
    backup.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    dump(backup/f'{UID}-before-demo-fix-{stamp}.json', previous)
    definition.update(id=previous['dashboard']['id'], version=previous['dashboard']['version'])
    response = http.post(base+'/api/dashboards/db', json={'dashboard':definition, 'overwrite':False,
                         'message':'Fix Geomap layers and expose 24h probabilities for demo'}, timeout=20)
    response.raise_for_status()
    saved = http.get(base+'/api/dashboards/uid/'+UID, timeout=15)
    saved.raise_for_status()
    definition = saved.json()['dashboard']
    if len(definition['panels']) != 9 or not next(p for p in definition['panels'] if p['id']==2)['options'].get('layers'):
        raise ValueError('dashboard_readback_mismatch')
    dump(ROOT/'dashboards/ptdll-wildfire.json', definition)
    evidence = {'url':base+response.json()['url'], 'version':definition['version'],
                'source_run_id':str(run_id), 'query_checks':checks,
                'model_retrained':False, 'predictions_modified':False}
    dump(ROOT/'dashboards/wildfire-demo-verification.json', evidence)
    print(json.dumps(evidence, indent=2))


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    main()
