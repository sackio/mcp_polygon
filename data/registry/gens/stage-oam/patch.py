#!/usr/bin/env python3
"""stage-oam: opra_minute_aggs_sorted avail_col window_start made a bar visible at its START (up to 60 s of look-ahead, the whole bar).
Add stamping.avail_offset_s 120: the bar starting t is visible at t + 120 s (bar end + 60 s vendor lag, MODELLED), the same rule as
massive_rest_stock_aggs and massive_rest_crypto_aggs. Found answering quantum-navigator 12-11 21:24Z (minute aggs for qe). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'opra_minute_aggs_sorted')
assert d['stamping'].get('avail_col') == 'window_start' and 'avail_offset_s' not in d['stamping'], d['stamping']
d['stamping'] = {**d['stamping'], 'avail_offset_s': 120}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
