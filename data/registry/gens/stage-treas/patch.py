#!/usr/bin/env python3
"""stage-treas: treasury_auctions_pit_v1 against the restated file (quantum-feed@0bf591cf1, sha cc937c83564e): sourced announcement and
result times, revisions.from 2026-11-27 (first pull), captured_col first_seen_at, has_result released with the results. Base: stage-rnblank.
Publish only after quantum-data swapped the file. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = {d['name']: d for d in ds}['treasury_auctions_pit_v1']
e['revisions']['from'] = '2026-11-27'; e['stamping']['captured_col'] = 'first_seen_at'
(p, v), = e['stamping']['field_avail'].items(); assert p.endswith('|primary_dealer_accepted)$') and v == 'result_ts'
e['stamping']['field_avail'] = {p[:-2] + '|has_result)$': v}
e['provenance']['producer'] += (' announce_ts RESTATED 2026-12-23 (quantum-feed@0bf591cf1; sources in the script RULES block): bills 16:00 ET (52-week 12:00) '
  'and notes/bonds next day 00:00 before 1991-05-07; 14:30 ET from then; 4-week bills 11:30 ET 2001-07-30..2002-08-11; 11:00 ET from 2002-08-08 (4-week from '
  '2002-08-12); a release that states its own time uses it; "for immediate release" = next day 00:00. result_ts fallback 16:00 ET from 1992, next day 00:00 before.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
