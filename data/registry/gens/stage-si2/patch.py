#!/usr/bin/env python3
"""Stage gen si2 (12-07): short_interest_pit_v1 typed flat columns short_interest + days_to_cover (float64), lifted from row_json by the
store builder beside ticker/settlement_date (navigator-8 703ef91b: the engine host parses no row_json; fund_book reads them).
value_kind both number. Storage stripped until quantum-data rebuilds (SI_STORE=<loc> puts it back). Usage: QF_PIPELINE=<qf> [BASE=<reg>] patch.py"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
for d in live['datasets']:
    if d['name'] == 'short_interest_pit_v1':
        d['schema']['short_interest'] = 'float64'; d['schema']['days_to_cover'] = 'float64'
        d['value_kind'] = {'short_interest': 'number', 'days_to_cover': 'number'}
        if os.environ.get('SI_STORE'): d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': os.environ['SI_STORE']}
        else: d.pop('storage', None); d.pop('mode', None)
ds = live['datasets']; al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al) if al else Q.generation(ds), 'datasets': ds, **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
