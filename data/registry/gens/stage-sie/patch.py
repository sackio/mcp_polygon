#!/usr/bin/env python3
"""stage-sie (on top of live gen 16030375e736): short_interest_pit_v1 event_time_col knowable_at_utc -> settlement_date. The door's last:n
orders by event_time desc, so with knowable_at_utc a late FINRA revision of an old settlement outranked a newer settlement (quantum-data gate
si_gate.py: 1,221/1,499 wrong at 12-01 14:29:59Z and 12-18 15:00Z, e.g. NOV 2021-06-15 over 2026-11-13). Stamping (avail_col knowable_at_utc,
latest_per key) is unchanged: quantum-reviewer's 12-07 per-key rule. revisions.class versioned -> revisable (from 2026-11-25 kept), so every record is served with X-QF-Revisable.
quantum-data 8b597d7c/b2b3ddcc, quantum-navigator 21cf954f. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('16030375e736')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
e = E['short_interest_pit_v1']; assert e['event_time_col'] == 'knowable_at_utc' and 'settlement_date' in e['schema']
e['event_time_col'] = 'settlement_date'
assert e['revisions'] == {'class': 'versioned', 'from': '2026-11-25'}
e['revisions']['class'] = 'revisable'  # FINRA revises history in place; one pull (11-25) of all before it. quantum-data b2b3ddcc, quantum-reviewer 1a3ff4a2
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
