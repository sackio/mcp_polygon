#!/usr/bin/env python3
"""splits_premarket: 03:30 ET re-pull of /v3/reference/splits -> refdata/splits.parquet, then corp_action_vintages.py,
so a split the vendor lists overnight has a first_seen_at in splits_vintages_v1 before the ~04:00 ET premarket.
(quantum-data/quantum-navigator ASK 12-01 89157bf8: 13/79 splits first seen after ex_date 04:00 ET with only the 06:50/17:50 captures.)
Same pull, columns and >=20000-row guard as src/mcp_massive/refdata_refresh.py::_splits; requests instead of httpx (massive-builders image).
k8s CronJob massive-splits-premarket (jobs.tsv). The key is read from the repo .env in-process, never argv."""
import os, subprocess, sys, time
import pandas as pd, requests
ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'
REF = ROOT + 'data/refdata/'
K = [l.split('=', 1)[1].strip() for l in open(ROOT + '.env') if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]
s = requests.Session(); s.headers['Authorization'] = f'Bearer {K}'
url, p, rows = 'https://api.massive.com/v3/reference/splits', {'limit': 1000, 'order': 'asc', 'sort': 'execution_date'}, []
while url:
    for a in range(6):
        r = s.get(url, params=p, timeout=180)
        if r.status_code != 429: break
        time.sleep(3 + 3 * a)
    r.raise_for_status(); j = r.json()
    rows += j.get('results', []); url, p = j.get('next_url'), None
if len(rows) < 20000:
    print(f'splits: suspicious count {len(rows)}, not written', flush=True); sys.exit(1)
df = pd.DataFrame(rows)[['ticker', 'execution_date', 'split_from', 'split_to', 'id']]
n0 = len(df); df = df.drop_duplicates()   # the vendor cursor can repeat a row across a page edge (12-08 03:30: ATNF, CTOUF twice each)
if df.id.duplicated().any():
    print(f'splits: {df.id.duplicated().sum()} ids with conflicting rows, not written', flush=True); sys.exit(1)
if len(df) < n0: print(f'splits: dropped {n0 - len(df)} exact duplicate rows', flush=True)
dst = REF + 'splits.parquet'; tmp = dst + '.tmp'
df.to_parquet(tmp, index=False); os.chmod(tmp, 0o644); os.replace(tmp, dst)
print(f'splits rewritten {len(df)}', flush=True)
sys.exit(subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'corp_action_vintages.py')]).returncode)
