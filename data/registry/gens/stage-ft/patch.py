#!/usr/bin/env python3
"""Serving-only gen (12-08, thread-quantum-navigator-5 74ec069c): asof:MACRO:fedfunds_target -> alfred_vintages_v1[series=DFEDTARU] (upper bound of
the target range; DFEDTARL also in the file, from 2008-12-16; mcp_polygon@c86347f). Same shape as asof:MACRO:gdp. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert "asof:MACRO:fedfunds_target" not in al
al['asof:MACRO:fedfunds_target'] = {'dataset': 'alfred_vintages_v1', 'col': 'value', 'event_col': 'date', 'ticker_col': None, 'filter': {'series': 'DFEDTARU'}}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
