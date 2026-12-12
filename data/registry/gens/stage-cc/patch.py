#!/usr/bin/env python3
"""stage-cc: capture_complete (serving field) on alpaca_assets_daily: every fetch is a full /v2/assets listing (37 fetches, 14,412-14,564 rows each, measured 12-12): qf-store day mode snapshots
event_time in [day+1 - 400 d, day+1) and refuses beyond_lookback for a requested ticker with no row in that window (quantum-navigator
12-11 23:20Z; a full-history snapshot of its 12.2M rows OOM-killed qf-store). No entry_sha256 moves. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
LB = {'alpaca_assets_daily': True}
for d in ds:
    if d['name'] in LB: d['capture_complete'] = LB[d['name']]
assert sum('capture_complete' in d for d in ds) == len(LB)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
