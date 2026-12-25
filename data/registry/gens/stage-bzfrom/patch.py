#!/usr/bin/env python3
"""stage-bzfrom: revisions.captures_from on benzinga_{earnings,ratings,guidance}_vintages_v1 (quantum-feed@1b3bb45bd, quantum-data/p2el).
The files changed format 2026-12-25 (event_at, superseded_utc; stage-earnts, stage-rgts). Their _snapshots folders keep the old-format
captures for file as-of reads; a store build that reads them logs every re-keyed row as withdrawn (669,903 for earnings). The builds
read only captures from the first new-format one on: the last _captures.tsv line written by those two publishes. No file or served-row change.
QF_PIPELINE must be a tree whose registry_v0.schema.json has captures_from."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
CF = {'benzinga_earnings_vintages_v1': '2026-12-25T15:40:50+00:00', 'benzinga_ratings_vintages_v1': '2026-12-25T15:41:48+00:00',
      'benzinga_guidance_vintages_v1': '2026-12-25T15:41:48+00:00'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
S = os.path.join(os.path.dirname(os.path.dirname(R)), 'data/refdata/_snapshots')
for n, t in CF.items():
    caps = [l.split('\t') for l in open(f'{S}/{n}/_captures.tsv').read().splitlines()[1:]]
    assert t in [c[0] for c in caps], (n, t)
    rv = by[n]['revisions']; assert 'captures_from' not in rv, rv
    rv['captures_from'] = t
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
