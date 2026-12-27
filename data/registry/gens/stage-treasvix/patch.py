#!/usr/bin/env python3
"""stage-treasvix: treasury_curve at the 21:00 ET rule (changed), cboe_vix_term_structure_pit_v1 (new). Entries are thread-quantum-data-20's, signed
quantum-reviewer@61d9296 with captures_from open; only captures_from is filled in here = CAP, the capture_at of each table's first snapshot by the signed
builder. Publish only after quantum-reviewer signs the final hashes and quantum-navigator says so. BASE env = registry to apply on, OUT env = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); O = os.environ.get('OUT') or G
CAP = {'treasury_curve': '2026-12-27T03:04:10Z', 'cboe_vix_term_structure_pit_v1': '2026-12-27T03:04:11Z'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; names = [d['name'] for d in ds]
for n, c in CAP.items():
    cap = [l.split('\t') for l in open(f'{R}/../refdata/_snapshots/{n}/_captures.tsv').read().splitlines()]
    assert any(x[0].replace('+00:00', 'Z') == c for x in cap), 'no such capture'
    e = json.load(open(f'{G}/entry_proposed_{n}.json')); assert e['name'] == n; e['revisions']['captures_from'] = c
    if n in names: ds[names.index(n)] = e
    else: ds.append(e)
rows = [(d['name'], Q.entry_sha256(d), 'changed' if d['name'] in old else 'new') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]
assert {r[0] for r in rows} == set(CAP), rows
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], str(old.get(r[0]))[:12], '->', r[1], r[2])
print('gen', live['generation'][:12], '->', out['generation'])
