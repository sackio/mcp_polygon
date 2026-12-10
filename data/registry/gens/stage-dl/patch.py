#!/usr/bin/env python3
"""cik_ticker_monthend_pit_v1: schema gains delisted_utc (timestamp_ns_utc), the vendor's delist date from the same (snap, ticker)
row of ticker_snapshots_monthend (quantum-data p1ei 12-10, plan:P20: security_events_pit_v1 derived_asof needs the day-level
delists of names with no Form 25, e.g. CWEN.A 2026-05-01, FITBO 2026-06-12, from a versions store). Stamping unchanged
(available_at = modelled_snap+1d | fetched | filled_earlier_snap); measured 0 rows with delisted_utc after snap+1d. Filled rows
carry null. Builder builders/cik_ticker_monthend_pit.py. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for d in ds:
    if d['name'] == 'cik_ticker_monthend_pit_v1':
        assert 'delisted_utc' not in d['schema']
        sc = d['schema']; d['schema'] = {k: v for k, v in sc.items() if k not in ('available_at', 'available_basis')}
        d['schema']['delisted_utc'] = 'timestamp_ns_utc'; d['schema']['available_at'] = sc['available_at']; d['schema']['available_basis'] = sc['available_basis']
        d['provenance']['producer'] += ' delisted_utc: the vendor delist date on the same (snap, ticker) source row (null on filled rows); never later than snap+1d.'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
