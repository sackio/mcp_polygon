#!/usr/bin/env python3
"""stage-bzkey (plan:P20). As-of key [ticker] -> [benzinga_id, ticker] on four Benzinga entries: two reports of one ticker on one day are two rows, not two versions of one.
thread-quantum-data-11 1e4ba313 (its make.py), signed quantum-reviewer@e8c0b26. BASE env = registry to apply on."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; N = {'benzinga_ratings_full', 'benzinga_guidance_full', 'benzinga_earnings_full', 'benzinga_estimates_pit_v1'}
for e in ds:
    if e['name'] in N:
        assert e['key'] == ['ticker'] and e['planted_future'] == {'key': {'ticker': '__planted__'}}, e['name']
        e['key'] = ['benzinga_id', 'ticker']; e['planted_future'] = {'key': {'benzinga_id': '__planted__', 'ticker': '__planted__'}}
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == N
out = {**live, 'generation': Q.generation(ds, al), 'datasets': ds}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
