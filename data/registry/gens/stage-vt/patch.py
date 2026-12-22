#!/usr/bin/env python3
"""stage-vt (on stage-dv 39901b64a11a): vx_futures_daily_pit_v1 provenance.kind computed -> fact, stamping.stamp_trusted true
(quantum-data 9d31942a). Without it build_versions floors every row to the 2026-12-22 21:34Z capture, so no replay before today
sees VX. CFE settlements are vendor values; the /10 rescale before 2007-03-26 is a unit fix. available_at is the schedule rule
trade_date 17:00 ET (INFERRED), not a per-row publication stamp; rows are labeled available_basis backfill. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('39901b64a11a'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'vx_futures_daily_pit_v1')
assert e['provenance']['kind'] == 'computed' and not e['stamping'].get('stamp_trusted')
e['provenance']['kind'] = 'fact'; e['stamping']['stamp_trusted'] = True
e['provenance']['producer'] += (
    ' Kind fact + stamp_trusted (quantum-data 9d31942a, 2026-12-22): settlements are CFE vendor values, never revised; the '
    'available_at stamp is the schedule rule trade_date 17:00 ET (INFERRED), trusted for history, so a row is visible from it '
    'rather than from the first capture (2026-12-22 21:34Z); every first-build row is available_basis backfill.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
