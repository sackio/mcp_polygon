#!/usr/bin/env python3
"""stage-lr (on stage-nf 859c28eb79ca): levinv_map_pit_v1 schema gains reset: string after underlying_index (quantum-data 363d7e75,
navigator 84c7a7aa): daily | weekly | monthly | quarterly as the fund name states it, null otherwise. Builder mcp_polygon@6e008d7.
File staging/levinv-1222b sha b6ba20b32f9f, 5,265 rows; every other column equals live 6f4d6a8e9306 (checked by massive). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('859c28eb79ca'), live['generation']
ds = live['datasets']; e = next(d for d in ds if d['name'] == 'levinv_map_pit_v1')
assert 'reset' not in e['schema']
sc = {}
for k, v in e['schema'].items():
    sc[k] = v
    if k == 'underlying_index': sc['reset'] = 'string'
assert 'reset' in sc; e['schema'] = sc
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
