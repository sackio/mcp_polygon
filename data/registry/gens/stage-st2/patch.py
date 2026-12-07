#!/usr/bin/env python3
"""Stage gen st2 (12-07): storage ON for stores quantum-data built on gen 19f43d19 / d1962bc5:
us_equity_rth_sessions_v1 + us_equity_session_phases_v1 (market_wide; msg 664b17f6), mind_events_v1 (entity subject; msg 8da827f5).
Serving fields only (mode/storage/entity_col/value_kind/market_wide); no entry hash moves. Usage: QF_PIPELINE=<qf> [BASE=<reg>] patch.py"""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
A = '/mnt/db/quantum/qf-data/asof/'
ST = {'us_equity_rth_sessions_v1': None, 'us_equity_session_phases_v1': None, 'mind_events_v1': 'subject'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
for d in live['datasets']:
    if d['name'] in ST:
        ent = ST[d['name']]; d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': A + d['name']}
        if ent: d['entity_col'] = ent; d.pop('market_wide', None)
        else: d.pop('entity_col', None); d['market_wide'] = True
        skip = set(d.get('key') or []) | {d.get('event_time_col')}
        d['value_kind'] = {c: 'number' for c, t in d['schema'].items() if c not in skip and re.match(r'^(float|int|uint|double)', str(t)) and not re.search(r'(_utc|_ns|_at|_ts)$', c)}
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
print('gen', out['generation'], 'moved', [d['name'] for d in live['datasets'] if Q.entry_sha256(d) != old[d['name']]])
