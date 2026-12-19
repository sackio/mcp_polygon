#!/usr/bin/env python3
"""cs_universe_v1 + ticker_sector_pit_v1: frontier kind schedule -> forward_schedule, max_age_s 93600. Both are snapshots captured only
on content change, so the frontier stayed at the last capture (cs_universe_v1 2026-12-10T20:47:59Z) and quantum-engine refused every
replay day from 12-11 (its ASSIGN 674b6ebf). With the kind set, every build of builders/cs_universe_sector_v1.py applies the sha-checked
rule (source sha256 equal to the newest capture -> frontier = build time). quantum-data ASSIGN 2026-12-19 487ad0b0, plan:P20."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}; by = {d['name']: d for d in ds}
for n in ('cs_universe_v1', 'ticker_sector_pit_v1'):
    assert by[n]['frontier'] == {'kind': 'schedule'}, by[n]['frontier']
    by[n]['frontier'] = {'kind': 'forward_schedule', 'max_age_s': 93600,
                         'schedule': 'daily builds ~12:13Z and ~12:42Z (quantum-data, builders/cs_universe_sector_v1.py); a new capture on content change, else the frontier advances to build time when the source sha256 equals the newest capture'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
