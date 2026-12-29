#!/usr/bin/env python3
"""stage-earncaps: revisions.captures_from of the two earnings pit tables (thread-quantum-data-11 4ea05df1, quantum-reviewer 37623bb5 condition 5): the
captures before the 2026-12-28 rebuild hold rows that were removed, so no store may read them. Neither table has a store yet. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
C = {'earnings_event_extended_hours_px_pit_v1': '2026-12-29T00:15:09Z', 'earnings_options_implied_move_pit_v1': '2026-12-29T00:15:10Z'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for d in ds:
    if d['name'] in C: assert 'captures_from' not in d['revisions']; d['revisions']['captures_from'] = C[d['name']]
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == set(C)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
