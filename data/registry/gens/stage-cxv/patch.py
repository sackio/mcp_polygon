#!/usr/bin/env python3
"""stage-cxv: conditions_ref_v1 schema adds ext_hours_volume_excluded (bool, curated): stocks sale_condition 8 Closing Prints and 22 Prior
Reference Price = true, every other code false; versions pulled before 2026-12-22 carry null. quantum-data ASSIGN fc0977cd (massive/p10z),
Ben #quantum-navigator 12-21 19:19 (no hard coding in qf-library). Basis empirical: qf-library c44023d16 (quantum-data 09ede9a3). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'conditions_ref_v1')
sch = {}
for k, v in e['schema'].items():
    if k == 'dropped': sch['ext_hours_volume_excluded'] = 'bool'
    sch[k] = v
e['schema'] = sch
e['provenance']['producer'] += ('; ext_hours_volume_excluded curated (stocks sale_condition 8 Closing Prints, 22 Prior Reference Price = true, '
    'every other code false; null on versions pulled before 2026-12-22): the codes extended-hours volume leaves out though the vendor marks '
    'cons_updates_volume true for both. Empirical, no exchange spec: matches the vendor /v2/aggs extended-hours minutes (qf-library c44023d16)')
import pyarrow.parquet as pq
SRC = os.environ.get('SRC') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/conditions_ref_v1.parquet'
assert pq.read_schema(SRC).names == list(sch), pq.read_schema(SRC).names
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
