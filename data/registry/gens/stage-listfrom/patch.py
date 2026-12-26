#!/usr/bin/env python3
"""stage-listfrom: exchange_listing_notices_v2 revisions.from 2026-12-13 -> 2026-12-28, no other change (thread-quantum-data-9 87f3df38;
quantum-navigator acca7c24, quantum-data 7cf12c4e). Rows before 12-28 are served at their own visible_at, not held to the first store build.
Publish only after quantum-reviewer signs and quantum-navigator says so. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'exchange_listing_notices_v2'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
e, = [d for d in ds if d['name'] == N]; assert e['revisions'] == {'class': 'immutable', 'from': '2026-12-13'}, e['revisions']
e['revisions']['from'] = '2026-12-28'
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(old[N], '->', rows[0][1]); print('gen', live['generation'][:12], '->', out['generation'])
