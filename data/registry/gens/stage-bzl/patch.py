#!/usr/bin/env python3
"""benzinga_{earnings,ratings,guidance}_vintages_v1 stamp on landed_at, not captured_at (quantum-data 035f439b 12-10; quantum-reviewer
measured captured_at leads readability by 756-885 s, probes/receipts/stage-bsf_ce91f8027724.json). The as-of stores hold landed_at null
on every capture before 12-06 (earnings 65,663 of 72,223; ratings 3,505 of 4,273; guidance 349 of 387), so avail_fallback fills those
with captured_at + 900 s, the builder's own fill (builders/benzinga_vintages.py; visible.py 9bf947a, contract qf 1c2e2fe97).
guidance's schema gains landed_at (the column is in both the refdata file and the store; the entry omitted it). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
N = {f'benzinga_{x}_vintages_v1' for x in ('earnings', 'ratings', 'guidance')}
hit = 0
for d in ds:
    if d['name'] not in N: continue
    hit += 1
    assert d['stamping'].get('avail_col') == 'captured_at', d['name']
    d['schema'].setdefault('landed_at', 'timestamp_ns_utc')
    d['stamping']['avail_col'] = 'landed_at'
    d['stamping']['avail_fallback'] = {'col': 'captured_at', 'offset_s': 900}
assert hit == 3, hit
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
