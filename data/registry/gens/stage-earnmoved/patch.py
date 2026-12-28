#!/usr/bin/env python3
"""stage-earnmoved: benzinga_earnings_full stamping.report_visible.moved = {"unless": ["actual_eps"]}, nothing else (thread-quantum-data-11 57a567ea /
69a62c45, p335; signed quantum-reviewer 43fd416, entry bf5333920ea5). BASE = the registry it goes on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'benzinga_earnings_full'; WANT = 'bf5333920ea56814d209780dc4bf1cf36a1170dc402b4f74df72675e847a8b8b'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; rv = next(d for d in ds if d['name'] == N)['stamping']['report_visible']
assert 'moved' not in rv; rv['moved'] = {'unless': ['actual_eps']}
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[:2] for r in rows] == [(N, WANT)], rows
prev = open(os.path.dirname(os.environ['BASE']) + '/entries_to_sign.tsv').read().splitlines()[1:] if os.environ.get('BASE') else []
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(x + '\n' for x in prev) + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
