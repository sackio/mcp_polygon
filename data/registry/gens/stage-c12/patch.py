#!/usr/bin/env python3
"""stage-c12 (on top of stage-sym22, supersedes it): symphony_codes12 served from 2010-01-04 (pit_from / revisions.from 2026-11-28 -> 2010-01-04).
The versions store is built by quantum-feed 5a1c4a5e0 (build_versions asof_via=vintage_dir): 5,309 versions over 4,267 dates 2010-01-04..2026-12-18
from 76,655 rows; each vintage is a capture at max(stamp, mtime); before the first vintage the catalog vintage_backfill 20261202T130453Z serves rows
at their own available_at (equals load.py's vintage read at 172 instants, 0 mismatch; quantum-data 1ee2a24a). Also carries stage-sym22
(symphony_ticker_v1 pit_from 2022-01-03). Ben #quantum-navigator 12-22 03:48; quantum-navigator 3b6fa047 / 89263a62. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
old = {d['name']: Q.entry_sha256(d) for d in json.load(open(f'{R}/registry_v0.json'))['datasets']}
live = json.load(open(f'{R}/gens/stage-sym22/registry_v0.json'))
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
assert E['symphony_ticker_v1']['pit_from'] == '2022-01-03'
e = E['symphony_codes12']; assert e['pit_from'] == '2026-11-28'
e['pit_from'] = '2010-01-04'; e['revisions']['from'] = '2010-01-04'
e['provenance']['producer'] += ('. History 2010-01-04.. : versions store from the vintage dirs (quantum-feed 5a1c4a5e0, asof_via=vintage_dir); '
    'each vintage is visible at max(stamp, mtime); before the first vintage the catalog vintage_backfill 20261202T130453Z serves rows at their own available_at')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
