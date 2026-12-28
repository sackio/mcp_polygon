#!/usr/bin/env python3
"""stage-noticename: exchange_listing_notices_v2 provenance, when the security names used for matching were captured (quantum-data f91235f8). Text only. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'exchange_listing_notices_v2'
ADD = (" Delisting rows carry the ticker of the security the notice names (pit_ticker_source 'security_named'), or none. The security names used for matching come from ticker_snapshots_monthend:"
       " month-ends through 2026-10-31 were captured by 2026-11-02, later ones at their fetched_at; the issuer Form 25 names in form25_security_class.parquet were captured 2026-12-28; no capture date is a visible time.")
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; p = next(d for d in ds if d['name'] == N)['provenance']
assert 'form25_security_class' not in p['producer']; p['producer'] = p['producer'].rstrip() + ADD
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
prev = open(os.path.dirname(os.environ['BASE']) + '/entries_to_sign.tsv').read().splitlines()[1:] if os.environ.get('BASE') else []
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(x + '\n' for x in prev) + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
