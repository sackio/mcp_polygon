#!/usr/bin/env python3
"""stage-sdf (on top of live gen 388da27a4472): stock_day_aggs_final_v1 storage.location server4 -> server5
(/mnt/server5/zquantum/qf-data/refdata/stock_day_aggs_final_v1/YYYY/MM). Measured 12-22 14:0xZ: server4 copy newest 2026-12-18, server5 copy
2026-12-21. massive/p100; tradedesk told old+new paths first. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('388da27a4472')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
s = E['stock_day_aggs_final_v1']['storage']
assert s['location'] == '/mnt/server4_store/zquantum/qf-data/refdata/stock_day_aggs_final_v1/YYYY/MM'
s['location'] = '/mnt/server5/zquantum/qf-data/refdata/stock_day_aggs_final_v1/YYYY/MM'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
