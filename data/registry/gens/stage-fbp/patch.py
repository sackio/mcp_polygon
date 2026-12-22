#!/usr/bin/env python3
"""stage-fbp (serving-only): financials_bulk_v1_pit retired, replacement fundamentals_asfiled_v1. Its store holds 9 rows of
5,957,634 read: event_time = period_end and pit_from 2026-11-15, so the build and the door drop every filing whose period ended
before 11-15 and a point read answered 0 rows (AAPL lookback_days 400 at 1797779079000000000; quantum-data 85fca8b1).
fundamentals_asfiled_v1 answers the same reads (AAPL 10-K 2026-09-26, ACN 10-Q 2026-11-30) at SEC acceptance time. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
assert 'fundamentals_asfiled_v1' in E and not E['financials_bulk_v1_pit'].get('retired')
E['financials_bulk_v1_pit']['retired'] = {'since': '2026-12-22', 'replacement': 'fundamentals_asfiled_v1 (keys {"ticker": [...]} accepted; rows at SEC acceptance time, pit_from 2015-01-10)',
    'reason': ('event_time = period_end with pit_from 2026-11-15: the store holds 9 rows of 5,957,634 read, every filing whose period '
               'ended before 2026-11-15 is cut, so a point read answered 0 rows for most tickers (quantum-data 85fca8b1)')}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
