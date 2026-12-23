#!/usr/bin/env python3
"""stage-pdf (on stage-u1k 3eef148f8f1d): pdufa_calendar_pit_v1 frontier {"kind":"schedule"} -> {"kind":"forward_schedule"}
(quantum-data 112c1b09, navigator 5f18c581). It is a calendar of future PDUFA dates: 68 rows with event_time 11-21..2027-06, all
visible 11-14 21:29 ET. Under schedule the door's default window stops at the build frontier (11-14), so every read answers 0 rows;
forward_schedule caps the window at the newest event_time published by as_of. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('3eef148f8f1d'), live['generation']
ds = live['datasets']; e = next(d for d in ds if d['name'] == 'pdufa_calendar_pit_v1')
assert e['frontier'] == {'kind': 'schedule'}, e['frontier']
e['frontier'] = {'kind': 'forward_schedule'}
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
