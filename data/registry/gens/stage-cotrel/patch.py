#!/usr/bin/env python3
"""stage-cotrel: CFTC history release dates (thread-quantum-data-22 8bb7679f; quantum-reviewer@5950f0e): avail_floor.releases on cftc_cot_disagg and
cftc_cot_tff, a caution on cftc_cot_legacy. Publish only after quantum-feed 894ba9461 or later runs in every registry reader and visible.py has
the releases rule (visible_releases.patch); catalog and registry go live together (cat.py). QF_PIPELINE = 894ba9461 or later. BASE env. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); X = json.load(open(f'{G}/entries.json'))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for d in ds:
    if d['name'] in ('cftc_cot_disagg', 'cftc_cot_tff'): assert 'avail_floor' not in d['stamping']; d['stamping']['avail_floor'] = X[d['name']]['avail_floor']
    if d['name'] == 'cftc_cot_legacy': assert 'CAUTION' not in d['provenance']['producer']; d['provenance']['producer'] += X[d['name']]['provenance.producer (append)']
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert sorted(r[0] for r in rows) == sorted(X)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
