#!/usr/bin/env python3
"""stage-nf (re-staged on stage-pdf 1aabc3a1d97d; first staged on stage-rn 361d13e3e3ec): news_finbert_v1.stamping computed_at_col/computed_backfill_s/computed_delay_s
(quantum-data 6a84fb30, thread-quantum-navigator-2 a6b9b564). Schema fields: quantum-feed 2d4d77aae (qd/scored-stamp, master in
chain24); builder support quantum-feed 565ac7554. Validate with QF_PIPELINE at 2d4d77aae. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('1aabc3a1d97d'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'news_finbert_v1')
assert 'computed_at_col' not in e['stamping'] and 'scored_at' in e['schema']
e['stamping'].update({'computed_at_col': 'scored_at', 'computed_backfill_s': 7200, 'computed_delay_s': 1800})
e['provenance']['producer'] += (
    '. Visibility (quantum-feed 565ac7554): a row scored within 2 h (computed_backfill_s 7200) of its known time is visible at '
    'scored_at; a later row was backfilled and is visible at known time + 30 min (computed_delay_s 1800; the live scorer\'s '
    'measured max is 28.3 min), avail_basis backfill_assumed_compute_delay_1800s. Scratch build: 12,725 live rows, 0 visible '
    'before scored_at; 32,195 backfill rows labeled (quantum-data, peer-reported)')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
