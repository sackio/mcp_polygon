#!/usr/bin/env python3
"""stage-oi2: options_oi_contract_daily_v1 visible at available_at = max(captured_at, landed_at + 60 s), not captured_at (quantum-reviewer 62b54a5:
the file lands seconds after its last captured_at, so a captured_at read sees rows before the file exists). Files from 12-11 carry landed_at from the
writer (options_oi_snapshot.py 9625445); 11-10..12-10 were backfilled with landed_at = file mtime (builders/options_oi_landed_backfill.py, k8s Job
massive-oi-landed-backfill). Schema gains landed_at, available_at. Patched onto the live gen. plan:P20 (p0nj)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'options_oi_contract_daily_v1')
d['schema'] = {**d['schema'], 'landed_at': 'timestamp_us_utc', 'available_at': 'timestamp_ns_utc'}
d['stamping'] = {**d['stamping'], 'avail_col': 'available_at'}
d['provenance']['producer'] += (" VISIBLE AT available_at = max(captured_at, landed_at + 60 s); landed_at = stamped at write (12-11+) or file mtime"
                                " (11-10..12-10, backfilled; quantum-reviewer 62b54a5).")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
