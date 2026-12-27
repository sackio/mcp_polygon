#!/usr/bin/env python3
"""stage-cotrel: CFTC release dates as avail_floor.releases on cftc_cot_disagg, cftc_cot_legacy (thread-quantum-data-22 ae7501bf, entries 9d1e64a09c6a,
quantum-reviewer@7e16868) and cftc_cot_tff (8bb7679f, entries 1fe22cba7bfa, quantum-reviewer@5950f0e). Publish only after quantum-feed 5a61dadd3 or later
runs in every registry reader and visible.py 8ee5ef5c1b36 is live; catalog and registry go live together (cat.py). BASE env = registry to apply on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); X = json.load(open(f'{G}/entries.json'))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for d in ds:
    if d['name'] in X: assert 'avail_floor' not in d['stamping'] and 'CAUTION' not in d['provenance']['producer']; d['stamping']['avail_floor'] = X[d['name']]['avail_floor']
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert sorted(r[0] for r in rows) == sorted(X)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
