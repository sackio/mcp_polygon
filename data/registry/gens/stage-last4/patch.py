#!/usr/bin/env python3
"""NEW entries, owner quantum-data, copied unchanged into entries_in.json / external_entries.json. Runs on live (or BASE=<registry>). Stops unless each hash is the one in WANT. FILES=1 also checks the source files (needed at publish). plan:P20"""
import json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); add = json.load(open(f'{G}/entries_in.json')); cat = {c['name']: c for c in json.load(open(f'{G}/external_entries.json'))}; WANT = json.load(open(f'{G}/want.json'))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; was = {d['name'] for d in ds}; T = ['name\tentry_sha256\tnew_or_changed']
for e in add:
    n = e['name']; h = Q.entry_sha256(e); assert n not in was, n; assert h == WANT[n], (n, h)
    if os.environ.get('FILES'): f = pq.ParquetFile(cat[n]['path']); assert set(f.schema_arrow.names) == set(e['schema']), n; assert f.metadata.num_rows >= cat[n]['rows'], n
    ds.append(e); T.append(f'{n}\t{h}\tnew')
al = live.get('aliases') or {}; out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}; Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write('\n'.join(T) + '\n'); print('gen', out['generation'], *T[1:], sep='\n')
