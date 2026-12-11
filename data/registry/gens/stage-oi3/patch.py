#!/usr/bin/env python3
"""stage-oi3: options_oi_contract_daily_v1 pit_from 2026-11-10 -> 2026-11-09 (quantum-data 02c493fc). event_time_col is oi_session; the first
capture (2026-11-10.parquet, captured 11-10 13:06Z, available_at >= 13:08Z) carries oi_session 2026-11-09, so build_versions' event_time >= pit_from
filter dropped all 818,793 of its rows. Visibility is unchanged (available_at). Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'options_oi_contract_daily_v1'); assert d['pit_from'] == '2026-11-10', d['pit_from']
d['pit_from'] = '2026-11-09'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
