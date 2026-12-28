#!/usr/bin/env python3
"""stage-surpexcl (plan:P20, p1qn). Assigned by quantum-data (2b6f5ab8): benzinga_surprise_firstseen_v1 skips the 1,763 rows its
2026-12-27T1820 capture repeats with restated times, so the store builds again. BASE env = registry to apply on."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'benzinga_surprise_firstseen_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; e = next(d for d in ds if d['name'] == N); assert 'exclude' not in e
e['exclude'] = {'path': '/mnt/nas/data/quantum/refdata/benzinga_surprise_firstseen_restated.parquet', 'key': ['benzinga_id', 'metric'],
                'on': 'first_seen', 'from': 'restated_from', 'to': 'restated_to'}
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]; assert {r[0] for r in rows} <= {N}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'], 'entry', old[N][:12], '->', Q.entry_sha256(e))
