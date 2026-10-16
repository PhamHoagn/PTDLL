"""Inspect OpenAQ temporal coverage without interpreting it as PM2.5 validity."""
import json
from collections import Counter
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent


def main():
    output = []
    for path in sorted((ROOT / 'data' / 'bronze' / 'OpenAQ').rglob('sensor-*-hours-page-*.json')):
        rows = json.loads(path.read_text(encoding='utf-8'))['results']
        if not rows:
            continue
        stamps = pd.to_datetime([row['period']['datetimeFrom']['utc'] for row in rows], utc=True)
        hours = int((stamps.max() - stamps.min()).total_seconds() / 3600) + 1
        patterns = Counter((str((r.get('coverage') or {}).get('expectedInterval')),
                            str((r.get('coverage') or {}).get('observedInterval')),
                            str((r.get('coverage') or {}).get('percentCoverage')),
                            str((r.get('coverage') or {}).get('percentComplete'))) for r in rows)
        item = {'sensor_id': path.name.split('-')[1], 'rows': len(rows),
                'first_utc': str(stamps.min()), 'last_utc': str(stamps.max()),
                'unique_hours': len(stamps.unique()), 'window_hours': hours,
                'missing_hours_within_observed_window': hours - len(stamps.unique()),
                'patterns': [{'expected_interval': k[0], 'observed_interval': k[1],
                              'percent_coverage': k[2], 'percent_complete': k[3], 'rows': n}
                             for k, n in patterns.items()],
                'has_flags': sum((r.get('flagInfo') or {}).get('hasFlags', False) for r in rows)}
        output.append(item)
    folder = ROOT / 'data' / 'quality'
    folder.mkdir(parents=True, exist_ok=True)
    (folder / 'openaq_source_audit.json').write_text(json.dumps(output, indent=2), encoding='utf-8')
    print(json.dumps(output, indent=2))


if __name__ == '__main__':
    main()
