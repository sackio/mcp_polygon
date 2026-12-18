#!/usr/bin/env python3
"""stage-p0vk: serving-only gen (aliases only, no dataset entry changes -> no signature). Adds asof:<K>:<name> keys for compiler
gap names whose evidence datasets hold the quantity directly as a column (aliases.tsv: key, dataset, col, event_col, ticker_col,
filter_json, rows, note; every col/filter checked against the dataset schema and a DISTINCT on the data). quantum-navigator ASSIGN
12-18 17:52Z (served-no-key.tsv, QN p3m). plan:P20"""
import csv, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))
ds = live['datasets']; al = dict(live.get('aliases') or {}); sch = {d['name']: d['schema'] for d in ds}
n = 0
for r in csv.DictReader(open(f'{G}/aliases.tsv'), delimiter='\t'):
    k = r['key']; assert k not in al, k; s = sch[r['dataset']]
    f = json.loads(r['filter_json']) if r['filter_json'].strip() else None
    for c in [r['col'], r['event_col'], r['ticker_col']] + list(f or {}):
        assert not c or c in s, (k, c)
    assert all(isinstance(v, str) for v in (f or {}).values()), k
    a = {'dataset': r['dataset'], 'col': r['col'], 'event_col': r['event_col'] or None, 'ticker_col': r['ticker_col'] or None, 'note': r['note']}
    if f: a['filter'] = f
    al[k] = a; n += 1
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
print('gen', out['generation'], 'aliases added', n)
