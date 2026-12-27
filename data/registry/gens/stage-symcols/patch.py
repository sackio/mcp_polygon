#!/usr/bin/env python3
"""stage-symcols: notation_version and data_revision (string, nullable) in the schema of symphony_ticker_v1 and codes_market_parquet
(quantum-data d63fb636, for the notation swap: writers quantum-feed d9e618eeb, 3bc684c15), and in symphony_ticker_v1 the two statements of
quantum-reviewer's condition 3 (quantum-data 51681f60). FROM env: also set that entry's revisions.from (test only).
Publish only after quantum-reviewer signs and quantum-navigator says so. BASE env = registry to apply on (default live). OUT env = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); O = os.environ.get('OUT') or G
N = ['symphony_ticker_v1', 'codes_market_parquet']; NEW = ('notation_version', 'data_revision')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; E = {d['name']: d for d in ds}
for n in N:
    assert not set(NEW) & set(E[n]['schema'])
    E[n]['schema'].update({c: 'string' for c in NEW})
e = E[N[0]]; assert e['revisions'] == {'class': 'versioned', 'from': '2026-11-05'}, e['revisions']
e['provenance']['producer'] += (' Letters dated before 2026-12-23 are as remade on 2026-12-23: what was served for them before that day was'
                                ' overwritten and is not kept. Restatements are kept only from 2026-12-23T19:49:24Z, the first vintage.')
if os.environ.get('FROM'):
    e['revisions']['from'] = os.environ['FROM']
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert sorted(r[0] for r in rows) == sorted(N)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation'])
