#!/usr/bin/env python3
"""stage-fwd3: frontier.kind "schedule" -> "forward_schedule" on benzinga_earnings_vintages_v1 (quantum-data 0afe5b4e), as
us_equity_rth_sessions_v2 has it. Both tables publish dates ahead; with "schedule" store_door._plan caps event_time at the build frontier, so mode
point never returned a scheduled date ahead (MSFT: newest 2026-10-28, stream 2027-01-27). Rows stay gated by visible_at. No bytes change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for n in ('benzinga_earnings_vintages_v1',):   # quad_witching_v1: refused until build_versions keeps the source-mtime frontier for file storage (quantum-reviewer 1037459f)
    d = next(x for x in ds if x['name'] == n); assert d['frontier']['kind'] == 'schedule', n; d['frontier']['kind'] = 'forward_schedule'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
