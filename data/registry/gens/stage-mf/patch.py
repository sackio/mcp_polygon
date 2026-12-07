#!/usr/bin/env python3
"""Signed gen (12-07, quantum-data d05af1fa): mcap_daily_pit_v1 params float_min_ratio 0.01, float_max_ratio 1.5 (bounds on
float_shares_est / shares; were a builder constant on the high side). Below min: float_shares_est NaN, float_flag=below_min_ratio
(filer unit errors in dei:EntityPublicFloat, e.g. BKD 1.3 meaning $1.3B -> 0.19 float shares; 63,245 rows / 360 tickers 2010+).
Above max: existing exceeds_shares behaviour. Builder refuses without them.
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
by['mcap_daily_pit_v1'].setdefault('params', {}).update({'float_min_ratio': 0.01, 'float_max_ratio': 1.5})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
