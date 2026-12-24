#!/usr/bin/env python3
"""stage-endcols: a column that says when a row ENDS or is REPLACED is known only later (quantum-navigator 8fa8942f): null
alfred_vintages_v1.realtime_end and factor_returns_v1.superseded_at at every as_of. Null is each file's own mark for a
row that is still current, and latest_per serves only the current row. No store rebuild. Base: stage-rnfull. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n, c in (('alfred_vintages_v1', 'realtime_end'), ('factor_returns_v1', 'superseded_at')):
    st = by[n]['stamping']; assert 'unsafe_fields' not in st and c in by[n]['schema']
    st['unsafe_fields'] = {'fields': [c], 'before': '9999-12-31',
        'note': f'{c} says when a later release replaced the row, unknown while the row is served: always null (= still current).'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
