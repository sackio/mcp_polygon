#!/usr/bin/env python3
"""stage-fwdix: frontier.kind "schedule" -> "forward_schedule" on pit_universe_top1000_v1 and alfred_vintages_v1, entries signed at
quantum-reviewer 150904c. Publish only when store-data runs patches/store_index_forward_schedule_1227.patch: without it both leave the
in-memory index (keyed read 4 -> 342 ms, 3 -> 124 ms; quantum-navigator 798401b4). nyse_mcap_breakpoints_pit_v1: schedule and producer text of the monthly
--append job (thread-quantum-data-6 b2768291); signed
quantum-reviewer@8340621 only once builder f2403e4c7ba3, table cd35b237dc24 and CronJob qd-nyse-mcap-breakpoints are live, else NO_BP=1. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
S = {'pit_universe_top1000_v1': '0b6cb680e7dd3a02f9f1eae8387d1545ec4ceb98db3751ddb0fcc0a8e9d152e7', 'alfred_vintages_v1': 'c64d87ae19ea5fe825a5775bdd04c3c521d91068cc9c09163a8de584dfe972a2'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
for d in ds:
    if d['name'] in S:
        assert d['frontier']['kind'] == 'schedule'; d['frontier']['kind'] = 'forward_schedule'; assert Q.entry_sha256(d) == S[d['name']], d['name']
if not os.environ.get("NO_BP"):
    b = next(d for d in ds if d['name'] == 'nyse_mcap_breakpoints_pit_v1'); assert 'no timed refresh yet' in b['frontier']['schedule'] and b['provenance']['producer'].count('mcp_polygon@64765a5') == 1
    b['frontier']['schedule'] = 'monthly: CronJob qd-nyse-mcap-breakpoints, 10:30 ET on the 2nd to 9th, adds the finished month'
    b['provenance']['producer'] = b['provenance']['producer'].replace('mcp_polygon@64765a5', 'mcp_polygon, builder file sha256 f2403e4c7ba3') + (' The monthly job runs --append: months already in the file are never recomputed, and a month is added once'
        " at least 90% of the previous month's n_firms have a market cap. The build refuses any month available before its newest market-cap row.")
    S[b['name']] = Q.entry_sha256(b); print(b['name'], S[b['name']])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{k}\t{v}\tchanged\n' for k, v in S.items()))
print('gen', live['generation'][:12], '->', out['generation'])
