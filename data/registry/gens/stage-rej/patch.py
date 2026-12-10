#!/usr/bin/env python3
"""cik_ticker_monthend_pit_v1: rows whose vendor cik the CIK gate rejected and recovery could not replace are KEPT with cik null,
cik_basis 'rejected' (quantum-data 12-10 32b80f6a, plan:P20: vendor cik 0000019481 on XLB/XLP/XLY/XLV rows dropped them; FIGI identity
and cs_universe_v1 read composite_figi from this store). +166,955 rows (2,449 tickers), 0 changes to existing rows' cik or figi;
stamping unchanged. Builder builders/cik_ticker_monthend_pit.py. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] == 'cik_ticker_monthend_pit_v1':
        assert 'rejected' not in d['provenance']['producer']
        d['provenance']['producer'] += " cik_basis 'rejected': the vendor cik failed the CIK gate and recovery found none; row kept with cik null (ticker/composite_figi still served)."
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
