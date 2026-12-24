#!/usr/bin/env python3
"""stage-csfloor: cs_universe_v1, cs_default_25 rows stamped no earlier than 2026-05-06 00:00 ET, the day the list entered qf_library
(quantum-data 102029d9, audit N17). No schema change. File: gens/stage-csfloor/out/cs_universe_v1.parquet. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'cs_universe_v1'); p = d['provenance']['producer']; assert 'stage-csfloor' not in p
d['provenance']['producer'] = p + (". RESTATED 2026-12-23 (gens/stage-csfloor): every cs_default_25 row has available_at and inputs_visible_at "
    "no earlier than 2026-05-06 00:00 ET, the day the list entered qf_library (quantum-feed c79431253); the same 25 tickers were already the QFI_CS_TICKERS default from 2026-02-25 15:30 ET (a561696b5), so the floor is late, never early; each FIGI's earlier versions collapse to its "
    "state at that time (25 rows). Reads as of an earlier time return no cs_default_25 member. sector_etfs is unchanged")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
