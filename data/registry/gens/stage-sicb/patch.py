#!/usr/bin/env python3
"""stage-sicb: sic_by_cik_pit_v1 schema + landed_basis (quantum-data ccf02340): the live file carries it since 12-23; without it in the schema
build_versions drops the column. logged_build = landed in a logged build; backfill_rule = stamped by rule after a filter change re-stamped old
filings (495 rows). No key, stamp or frontier change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'sic_by_cik_pit_v1'); assert 'landed_basis' not in d['schema']
d['schema']['landed_basis'] = 'string'
d['provenance']['producer'] += '. landed_basis: logged_build = the row landed in a logged build; backfill_rule = stamped by rule, after a filter change re-stamped old filings (495 of 19,894 rows on 2026-12-23)'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
