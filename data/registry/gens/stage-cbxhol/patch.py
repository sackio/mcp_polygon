#!/usr/bin/env python3
"""stage-cbxhol: cboe_index_daily_pit_v1, VIX closes of days the exchange was closed stamped 08:00 ET on the next session, not 21:45 ET that
day (quantum-reviewer eb5b478a). File out/cboe_index_daily_pit_v1.parquet. No schema change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
p = next(x for x in ds if x['name'] == 'cboe_index_daily_pit_v1')['provenance']; o = 'modelled (Cboe posts the close 17:40-21:40 ET)'; assert o in p['producer']
p['producer'] = p['producer'].replace(o, o + ', and 08:00 ET on the next session for a day the exchange was closed (34 VIX rows, restamped 2026-12-23)')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
