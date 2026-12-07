#!/usr/bin/env python3
"""Serving-only gen (12-07): storage on for cik_ticker_monthend_pit_v1 (9,547,494 rows) and security_type_monthend_pit_v1 (5,846,495 rows), quantum-data qd-cikst-asof-1207 on f64da7658709. No entry hash moves.
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] in ('cik_ticker_monthend_pit_v1', 'security_type_monthend_pit_v1'):
        d['mode'] = 'reference'   # like mind_events_v1: read on demand at the harness clock
        d['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + d['name']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
