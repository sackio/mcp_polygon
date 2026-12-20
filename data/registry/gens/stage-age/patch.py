#!/usr/bin/env python3
"""cs_universe_v1 + ticker_sector_pit_v1: frontier max_age_s 93600 -> 360000 (100 h). Their inputs land only on NYSE sessions, so 26 h
refused every live load_now from Saturday afternoon to Monday's build; 100 h covers a Friday frontier through Tuesday's build after a
Monday holiday. A missed trading day is still caught by the catalog STALE check (session-counted, mcp_polygon@96287a7).
openbb e3d429e9; quantum-navigator 8a59034f 2026-12-19, plan:P20."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}; by = {d['name']: d for d in ds}
for n in ('cs_universe_v1', 'ticker_sector_pit_v1'):
    f = by[n]['frontier']
    assert f['kind'] == 'forward_schedule' and f['max_age_s'] == 93600, f
    f['max_age_s'] = 360000
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
