#!/usr/bin/env python3
"""stage-obf (on top of live gen 22809110d28d): massive_rest_option_contracts revisions.backfill_floor = true, so store_door keeps the
build floor before revisions.from 2026-11-30 (its pre-11-30 vendor as_of re-pull was refused as a PIT source, quantum-reviewer 3bc5964;
door rule quantum-feed@bb951027b, reviewer b04c7d2). quantum-data f59d5a6d, navigator 59cb0725. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('22809110d28d')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
e = E['massive_rest_option_contracts']; assert e['revisions'] == {'class': 'versioned', 'from': '2026-11-30'}
e['revisions']['backfill_floor'] = True
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
