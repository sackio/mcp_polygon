#!/usr/bin/env python3
"""stage-stmx: security_type_monthend_pit_v1 gains primary_exchange (thread-quantum-library-12 f3191435, for ssr:rule_201 before 2026-11-15).
File out/security_type_monthend_pit_v1.parquet (add_column.py: every other column unchanged). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(x for x in ds if x['name'] == 'security_type_monthend_pit_v1'); assert 'primary_exchange' not in e['schema']
e['schema']['primary_exchange'] = 'string'; e['value_kind']['primary_exchange'] = 'code'
e['provenance']['producer'] += (" primary_exchange (added 2026-12-23): the MIC in the same vendor row as the type (a filled_earlier_snap row: the row it was filled from; "
    "the 303 prior_day_listing rows: the nearest earlier month-end, at most 62 days back, else null); null on bar_no_snap rows and wherever the vendor gives none "
    "(about 40% of active rows 2003-2009, 25% in 2012, none missing 2015-2025).")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
