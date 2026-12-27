#!/usr/bin/env python3
"""stage-tirfrom: ticker_identity_runs_v1 revisions.from 2026-11-28 -> 2026-11-29 so rows keep their own 2026-11-28 12:11:36Z floor instead of the first
logged build (thread-quantum-data-22 daa912cb). Needs quantum-reviewer's signature and quantum-navigator's go. BASE env = registry to apply on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'ticker_identity_runs_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
d = next(d for d in ds if d['name'] == N); assert d['revisions']['from'] == '2026-11-28'; d['revisions']['from'] = '2026-11-29'
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
