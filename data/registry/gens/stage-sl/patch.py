#!/usr/bin/env python3
"""Signed gen (12-07): 4 NEW replay slot-store entries (navigator a24e7e45 ruled the slot cut a store; quantum-data 1d9a189c,
entries verbatim from gens/stage-sl/slot-entries.json, builder quantum-feed@41e207815 qd/slot-rgcap which refuses a lane whose
_slots entry is missing). Usage: QF_PIPELINE=<pipeline> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
new = json.load(open(f'{G}/slot-entries.json'))
assert len(new) == 4 and not ({e['name'] for e in new} & set(old))
ds.extend(new)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
