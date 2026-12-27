#!/usr/bin/env python3
"""stage-covnote2: coverage_note (unsigned serving field) on iborrowdesk_daily_v1 (thread-quantum-data-22 792d1871). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
NOTE = {'iborrowdesk_daily_v1': 'Rows pulled before 2026-12-13 keep a modeled time: each is served from the next NYSE open after its date, although most were first pulled between 2026-11-13 and 2026-12-12. Rows pulled from 2026-12-13 on that are dated earlier are served from the time they were pulled.'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; n = 0
for d in ds:
    if d['name'] in NOTE: d['coverage_note'] = NOTE[d['name']]; n += 1
assert n == 1 and all(Q.entry_sha256(d) == old[d['name']] for d in ds), 'a signed hash moved'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n')
print('gen', live['generation'][:12], '->', out['generation'], 'no signed hash moved')
