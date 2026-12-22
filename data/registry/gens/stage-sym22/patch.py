#!/usr/bin/env python3
"""stage-sym22: symphony_ticker_v1 served from its first row: pit_from 2026-11-24 -> 2022-01-03 (Ben #quantum-navigator 12-22 03:48
"add symphony context as a factor and use it to find similar days"; quantum-navigator ASSIGN 89263a62, quantum-data 244daaf7).
Measured on the source (regime-atlas-v1/export/codes_ticker/2022..2026.parquet, 13.9M rows): one model version per year, older than
the rows it codes (2022 rows v2021a ... 2026 rows v2025a); every row before the live export carries asof_late = true and
available_at = row_available_utc = knowable_utc = the next day 09:00 ET (modelled, not observed). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
e = E['symphony_ticker_v1']; assert e['pit_from'] == '2026-11-24'
e['pit_from'] = '2022-01-03'
e['provenance']['producer'] = (
    'library-3 regime-atlas export (Symphony), written by qd-symphony-market-core. History 2022-01-03.. is a walk-forward backfill: '
    'each year is coded by a model version fitted before it (2022 v2021a ... 2026 v2025a); its rows carry asof_late = true and '
    'available_at = the next day 09:00 ET (modelled: the row was written later, at backfill). Live export rows carry the observed '
    'write time (asof_late = false).')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
