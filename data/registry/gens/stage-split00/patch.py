#!/usr/bin/env python3
"""stage-split00: split_factors_pit_v1 'assumed' rows are public from 00:00 ET of the ex-date, as /v3/reference/splits gives them in
replay (quantum-navigator 0a976e0d 12-24; was 04:00 ET, served from 04:01, after the first premarket prints). Text only here: the
stamps come from quantum-data's builder (patches/split-assumed-midnight-1224.patch), then a FULL store rebuild. Publish the two
together. Base: stage-rgts. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); p = next(d for d in ds if d['name'] == 'split_factors_pit_v1')['provenance']
a = "= 04:00 ET on the ex-date, a rule and not an observed announcement: the split is in effect by then"
assert p['producer'].count(a) == 1
p['producer'] = p['producer'].replace(a, "= 00:00 ET on the ex-date (04:00 before the rebuild of 2026-12), a rule and not an observed announcement: the split is in effect from then")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
