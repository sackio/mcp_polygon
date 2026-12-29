#!/usr/bin/env python3
"""stage-symbackfill: symphony_ticker_v1 provenance, letters dated before 2026-12-23 (quantum-data/p28j, 130426b5), and us_equity_open_gaps_pit_v1
provenance, split_basis withheld and spinoff_assumed. Text only. Run in the same step as switch_catalog.py. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
S = {'symphony_ticker_v1': [("Letters dated before 2026-12-23 are as remade on 2026-12-23: what was served for them before that day was overwritten and is not kept. "
       "Restatements are kept only from 2026-12-23T19:49:24Z, the first vintage.",
       "The table built 2026-12-22 07:36 ET is the first vintage kept (2026-12-22T12:36:00Z). Session 2026-12-22's letters are served from 2026-12-23 00:38 ET, "
       "the build that first held them. Letters changed by the 2026-12-23 export were captured 2026-12-23T19:49:24Z (visible_at) and are served from 2026-12-24 17:22 ET, the first logged build after that capture. "
       "Rewrites before 2026-12-22 were not captured.")],
     'us_equity_open_gaps_pit_v1': [("and a live reader would have had ratio 1.",
       "and a live reader would have had ratio 1: skip these rows. split_basis withheld = there is no usable ratio: do not compare prev_close with that day's prices.")]}
if os.environ.get('ONLY'): S = {k: v for k, v in S.items() if k == os.environ['ONLY']}   # 12-28: symphony_ticker_v1 published alone, the gaps text waits for its 8 rows
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for n, subs in S.items():
    p = next(d for d in ds if d['name'] == n)['provenance']
    for a, b in subs:
        assert p['producer'].count(a) == 1, (n, a); p['producer'] = p['producer'].replace(a, b)
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == set(S)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
