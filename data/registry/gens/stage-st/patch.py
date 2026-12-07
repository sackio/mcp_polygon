#!/usr/bin/env python3
"""Stage gen st (12-07): storage ON for stores quantum-data built on gen 272da595 (msg bb5ee816): iborrowdesk_daily_v1, alpaca_assets_daily.
Serving fields only (mode/storage/entity_col/value_kind); no entry hash moves. Usage: QF_PIPELINE=<qf> patch.py"""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
ST = {'iborrowdesk_daily_v1': ('ticker', '/mnt/db/quantum/qf-data/asof/iborrowdesk_daily_v1'),
      'alpaca_assets_daily': ('symbol', '/mnt/db/quantum/qf-data/asof/alpaca_assets_daily')}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
for d in live['datasets']:
    if d['name'] in ST:
        ent, loc = ST[d['name']]; d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': loc}; d['entity_col'] = ent
        skip = set(d.get('key') or []) | {d.get('event_time_col')}
        d['value_kind'] = {c: 'number' for c, t in d['schema'].items() if c not in skip and re.match(r'^(float|int|uint|double)', str(t)) and not re.search(r'(_utc|_ns|_at|_ts)$', c)}
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
print('gen', out['generation'], 'moved', [d['name'] for d in live['datasets'] if Q.entry_sha256(d) != old[d['name']]])
