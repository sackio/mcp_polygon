#!/usr/bin/env python3
"""stage-bzr: NEW benzinga_ratings_firstseen_v1 (quantum-data 457bec04): our own first sighting of each Benzinga rating version, a 5-min poll
of /benzinga/v1/ratings through the door, live since 2026-12-23 20:45Z. quantum-data's draft entry, without its _note (moved to the producer
text). Stays a versions store written by its recorder, not store.put: visible_at = the poll time, not store-data's receipt + 60 s. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'benzinga_ratings_firstseen_v1'; assert not any(x['name'] == N for x in ds)
d = json.load(open(f'{G}/draft.json')); assert d['name'] == N; d.pop('_note')
d['provenance']['producer'] += ('. A rewrite (new last_updated) is a new version of its benzinga_id. Ratings last updated before 2026-12-23 20:30Z are not held: '
                                'use benzinga_ratings_vintages_v1 for them. A rating the vendor deletes stays served. date + time is NOT when a rating became readable (Benzinga enters old ratings late, '
                                'with an old date and the time of entry): use first_seen_at')
ds.insert(ds.index(next(x for x in ds if x['name'] == 'benzinga_ratings_vintages_v1')), d)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
