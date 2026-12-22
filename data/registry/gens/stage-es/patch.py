#!/usr/bin/env python3
"""stage-es (on stage-vf 56034fc88b30): the 27 econ_numbers_benzinga_v1 event aliases filter on series (the builder's canonical
country.SERIES_QUAL, series_of() in builders/econ_numbers_benzinga.py, month suffix / punctuation / name variants collapsed) instead of one
exact metric label (thread-quantum-navigator-1 6694ca94: "CPI (YoY)" has no 2025 rows; 2025 prints sit under "CPI (YoY) (Aug)" etc.).
Measured on the store 12-22: series rows >= metric rows for every alias, e.g. ISM_MANUFACTURING 109 -> 181, UMICH_SENTIMENT 104 -> 267,
ADP 40 -> 174, CHALLENGER_JOB_CUTS last print 2026-02-05 -> 2026-06-04. plan:P20"""
import json, os, sys, importlib.util as U
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
s = U.spec_from_file_location('econ', os.path.join(R, 'builders', 'econ_numbers_benzinga.py')); E = U.module_from_spec(s); sys.argv = sys.argv[:1]; s.loader.exec_module(E)
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('56034fc88b30'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'series' in next(d for d in ds if d['name'] == 'econ_numbers_benzinga_v1')['schema']
n = 0
for k, v in al.items():
    if v.get('dataset') != 'econ_numbers_benzinga_v1': continue
    mt = v['filter']['metric']; sr = E.series_of(mt, 'US'); assert sr and sr.startswith('US.'), (k, mt, sr)
    v = dict(v); v['filter'] = {'series': sr}; v['note'] = v['note'] + f' series {sr} (all label variants; was metric "{mt}")'; al[k] = v; n += 1
assert n == 27, n
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases changed', n)
