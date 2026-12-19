#!/usr/bin/env python3
"""massive_rest_option_contracts: event_time_col pulled_at -> event_at (new column = as_of 00:00 ET, not before pit_from 2026-11-30), so
store:data's `last 1` per ticker is the newest visible as_of. pulled_at let a backfill row pulled 12-10 outrank a newer capture
(38 contracts). quantum-reviewer ASSIGN 2026-12-19 260d30db, plan:P20. Check: builders/options_contracts_asof_v1.py --check."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
e = next(d for d in ds if d['name'] == 'massive_rest_option_contracts')
assert e['event_time_col'] == 'pulled_at' and e['pit_from'] == '2026-11-30'
e['event_time_col'] = 'event_at'; e['schema']['event_at'] = 'timestamp_us_utc'
e['provenance']['producer'] += '. event_at (2026-12-19) = as_of 00:00 ET, not before pit_from: the event time, so the newest row per ticker is the newest visible as_of'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
