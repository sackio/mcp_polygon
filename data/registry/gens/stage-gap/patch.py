#!/usr/bin/env python3
"""stage-gap (on 32657066854e): sec_exhibit21_pit_v1 frontier drops expected_gap_days 13 — a one-off immutable build (2026-12-08,
rebuild on demand), so the qd-tick store_freshness leg flagged it stale at 18.2d (quantum-data f9acc03c). Same shape as
cboe_vx_history_pre2013 / mind_events_backfill. (sp500_membership_pit_v1 keeps gap 44: it now rebuilds daily in refresh_misc, mcp_polygon@5fb4f14.) plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('32657066854e'), live['generation']
ds = live['datasets']; e = {d['name']: d for d in ds}['sec_exhibit21_pit_v1']
assert e['frontier'].get('expected_gap_days') == 13
e['frontier'] = {k: v for k, v in e['frontier'].items() if k != 'expected_gap_days'}
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
