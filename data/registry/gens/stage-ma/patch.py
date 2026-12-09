#!/usr/bin/env python3
"""Serving-only gen (12-09, quantum-data ee087f2a): adds aliases.json's four asof:MACRO legs (f46f760 minus cpi, a971c84)
for the evolver's asof-unresolved rows: vix_close -> vix_daily_cboe.close; jobless_claims/ppi/retail_sales ->
macro_surprise_alfred_v1.first_print (ICSA level, PPIFIS pct, RSAFS pct). Patched onto the live gen rather than re-exported
with registry_v0.py, whose source has drifted (vix_daily_cboe fails validate). Aliases are outside entry_sha256. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
src = json.load(open(f'{R}/aliases.json')); src = src.get('aliases', src)
for k in ('asof:MACRO:vix_close', 'asof:MACRO:ppi', 'asof:MACRO:jobless_claims', 'asof:MACRO:retail_sales'):
    assert k not in al; al[k] = src[k]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
