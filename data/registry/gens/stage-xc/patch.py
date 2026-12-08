#!/usr/bin/env python3
"""Signed gen (12-08, Ben #quantum-navigator 13:54Z, quantum-navigator 3c8ddc1a): us_equity_rth_sessions_v1 + us_equity_session_phases_v1
provenance.producer -> the exchange_calendars XNYS package (pinned 4.13.2, mcp_polygon@bf764c8), append-only; phases frontier
schedule names the nightly qd-sessions-asof like the sessions entry. Values unchanged (0 diffs 2003..2028). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
P = ("data/registry/builders/us_equity_rth_sessions.py (mcp_polygon@bf764c8) over the exchange_calendars package XNYS, pinned 4.13.2 "
     "and recorded in each row's source; append-only: a changed or dropped session lands as a new version known at build time; "
     "documented unscheduled closures keep their notice time; + venue extended/overnight hours")
for n in ('us_equity_rth_sessions_v1', 'us_equity_session_phases_v1'):
    by[n]['provenance'] = {**by[n]['provenance'], 'producer': P}
by['us_equity_session_phases_v1']['frontier'] = {**by['us_equity_session_phases_v1']['frontier'],
    'schedule': by['us_equity_rth_sessions_v1']['frontier']['schedule']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
