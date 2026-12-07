#!/usr/bin/env python3
"""Serving-only gen (12-07, quantum-data c892b43b p199): storage + mode for the 4 event lanes (versions stores built from master
c7faa9de4 under gen dcd220a20322) and event:<name> aliases. Serving fields and aliases are outside entry_sha256. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n, ent in (('quad_witching_v1', None), ('ipo_events_v1', 'ticker'), ('lockup_expiration_v1', 'ticker'), ('btc_halving_v1', None)):
    d = by[n]; d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{n}'}
    if ent: d['entity_col'] = ent
    else: d['market_wide'] = True
d = {'quad_witching': ('quad_witching_v1', 'event_date', None), 'ipo': ('ipo_events_v1', 'event_date', 'ticker'),
     'lockup_expiration': ('lockup_expiration_v1', 'event_date', 'ticker')}
for k, (ds_, col, t) in d.items():
    assert 'event:' + k not in al; al['event:' + k] = {'dataset': ds_, 'col': col, 'event_col': col, 'ticker_col': t}
al['event:btc_halving'] = {'dataset': 'btc_halving_v1', 'col': 'expected_halving_utc', 'event_col': 'event_date', 'ticker_col': None,
                           'note': 'daily forecast: col is the expected halving time as known on event_date (the forecast day)'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
