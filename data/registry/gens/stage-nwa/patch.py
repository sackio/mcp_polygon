#!/usr/bin/env python3
"""nws_alerts_live_v1: pit_from 2026-10-29, modes [live, replay] (quantum-navigator 12-10 ae474636, plan:P20). Our own forward
capture of api.weather.gov alerts: avail_col received_at (capture time; 0 rows with received_at < sent; first capture 2026-10-29
01:37Z, 10,122 rows in 43 day files; the 20 backfill=true rows were received at that first run, 6 min+ after sent). Stamping unchanged.
Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] == 'nws_alerts_live_v1':
        assert d['pit_from'] is None and d['stamping']['avail_col'] == 'received_at'
        d['pit_from'] = '2026-10-29'; d['modes'] = ['live', 'replay']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
