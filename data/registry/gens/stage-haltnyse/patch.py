#!/usr/bin/env python3
"""stage-haltnyse: us_trading_halts provenance names NYSE's halt history as second source of resumes (thread-quantum-data-1 7e488ad2). Text only. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
T = ("Since 2026-12-28 a halt still open in the Nasdaq records takes its resume from NYSE's trade-halt history CSV (all listing exchanges, internal use only), read every 10 min by the same capture. "
     "NYSE gives no publication time, so such a resume is served only from our read of it: known_basis MEASURED, and backfill true for the first read. A replay of an earlier date sees the halt open. "
     "A NYSE halt with a blank resume takes the next halt's when it was still on. ")
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; e = next(d for d in ds if d['name'] == 'us_trading_halts'); p = e['provenance']
assert p['producer'].count('TRAPS') == 1 and 'NYSE' not in p['producer']
p['producer'] = p['producer'].replace('TRAPS', T + 'TRAPS')
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == ['us_trading_halts']
prev = open(os.path.dirname(os.environ['BASE']) + '/entries_to_sign.tsv').read().splitlines()[1:] if os.environ.get('BASE') else []
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(x + '\n' for x in prev) + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
