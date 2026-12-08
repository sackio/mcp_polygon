#!/usr/bin/env python3
"""Signed gen (12-08, Ben #quantum-navigator 15:58Z, a9g): us_equity_rth_sessions_v1 + us_equity_session_phases_v1 — every scheduled
XNYS session is known from the table start 2003-01-02 00:00 ET, not Jan 1 of the prior year (builders/us_equity_rth_sessions.py
restamp, mcp_polygon@81cde31; live files restamped in place: 21,628 rows). The 6 UNSCHED closures keep known_at = the exchange notice;
a read of the scheduled version before the notice is marked revisable (visible.py: revisable_until). Test tests/test_sessions_a9g.py:
a 2024-03-01 read returns all 252 2024 sessions (and 2028); fails on the pre-restamp file. Only provenance moves; schema unchanged. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
P = ('data/registry/builders/us_equity_rth_sessions.py (mcp_polygon@81cde31) over the exchange_calendars package XNYS, pinned 4.13.2 and '
     'recorded in each row\'s source; every scheduled session known from the table start 2003-01-02 00:00 ET (Ben a9g 12-08: replay reads the '
     'full table at any t); the 6 documented unscheduled closures are CLOSED versions known at the exchange notice, and the scheduled '
     'version before the notice is read as revisable (revisable_until); append-only after that: a changed or dropped session on a '
     'deliberate pin bump lands as a new version known at build time; + venue extended/overnight hours')
for n in ('us_equity_rth_sessions_v1', 'us_equity_session_phases_v1'):
    d = by[n]; assert d['pit_from'] == '2003-01-02'; d['provenance'] = {'kind': 'fact', 'producer': P}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
