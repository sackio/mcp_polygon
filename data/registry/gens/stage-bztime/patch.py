#!/usr/bin/env python3
"""stage-bztime: 11 Benzinga entries served at their report time (stamping.report_visible, quantum-data/p2oh; entries_diff.json from
thread-quantum-data-11 bec976d8, signed quantum-reviewer@e9d759f and @19dd9e9). Goes live only on its "tables in" DM, in the same minutes as
the 11 table files, with store, publisher and checkout on quantum-feed 63148e1e7 or later. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
diff = json.load(open(f'{G}/entries_diff.json')); by = {d['name']: d for d in ds}; assert len(diff) == 11
old = {n: Q.entry_sha256(d) for n, d in by.items()}
for n, x in diff.items():
    for k in set(x['before']) | set(x['after']):
        assert by[n].get(k) == x['before'].get(k), f'{n}.{k} moved since the diff was made'
        if k in x['after']: by[n][k] = x['after'][k]
        else: by[n].pop(k)
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == set(diff)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(*r)
print('gen', live['generation'][:12], '->', out['generation'])
