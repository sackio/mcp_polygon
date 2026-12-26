#!/usr/bin/env python3
"""stage-splitfrom: revisions.captures_from on split_factors_pit_v1 (quantum-reviewer 86ee0ecc; quantum-data/p2lo, p2kj).
quantum-feed 2ec1cd10e reopens version 3 of FTEL 2026-01-08, UBXG 2026-05-22 and WTO 2026-02-17 (superseded_utc cleared). A store
build reading older captures keeps their closing marker and drops those splits. Builds read only captures from the first capture of a
file 2ec1cd10e built: ee6af81129d7 (published 2026-12-26 04:02Z by qd-pit-v1-hourly; = the candidate signed in 86ee0ecc).
Signed in advance if captures_from is the only change from live 41b6fd2a6fae. CF env = that capture's capture_at (checked here).
QF_PIPELINE must be a tree whose registry_v0.schema.json has captures_from."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
N, SHA, CF = 'split_factors_pit_v1', 'ee6af81129d7d724255e00533554fcedcae7af3ce9981685a01a9276c5521257', os.environ['CF']
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
assert old[N].startswith('41b6fd2a6fae'), old[N]
S = os.path.join(os.path.dirname(os.path.dirname(R)), 'data/refdata/_snapshots')
caps = [l.split('\t') for l in open(f'{S}/{N}/_captures.tsv').read().splitlines()[1:]]
first = [c for c in caps if c[2] == SHA][0]; assert first[0] == CF, (first, CF)
rv = by[N]['revisions']; assert 'captures_from' not in rv, rv
rv['captures_from'] = CF
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
