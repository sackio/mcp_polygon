#!/usr/bin/env python3
"""stage-qd4: four NEW signed quantum-data entries in one gen: stage-exit13f + dnd-1225/v2/pub1 (add.json copied unchanged). Runs on live; stops unless each hash is the signed one. plan:P20"""
import json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); a = json.load(open(f'{G}/add.json')); x = json.load(open(f'{G}/../stage-exit13f/entry_in.json'))
signed = dict(a['signed'], sec_13f_exiters_pit_v1=None); add = a['entries'] + [x['entry']]; cat = a['catalog'] + [x['catalog']]
live = json.load(open(f'{R}/registry_v0.json')); ds = live['datasets']; was = {d['name'] for d in ds}; T = ['name\tentry_sha256\tnew_or_changed']
for e in add:
    n = e['name']; h = Q.entry_sha256(e); assert n not in was, n; assert h == signed[n] or (signed[n] is None and h.startswith('21d7aef982bf')), (n, h)
    p = [c for c in cat if c['name'] == n][0]['path']; assert set(pq.ParquetFile(p).schema_arrow.names) == set(e['schema']), n
    ds.append(e); T.append(f'{n}\t{h}\tnew')
al = live.get('aliases') or {}; out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}; Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); json.dump(cat, open(f'{G}/external_entries.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write('\n'.join(T) + '\n')
print('gen', out['generation'], *T[1:], sep='\n')
