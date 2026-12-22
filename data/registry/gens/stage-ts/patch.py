#!/usr/bin/env python3
"""stage-ts: (1) dollar_volume_rank_pit_v1 + type_basis (navigator a500a93e): a NULL listing type is filled from the ticker's next
typed snap when that row is the same listing (same composite FIGI; no FIGI -> same CIK), type_basis filled_next_snap; a reused ticker
stays UNKNOWN (type_basis none); typed rows type_basis snap. (2) total_returns_daily_v1 revisions.from 2026-12-23 + outage 12-08..12-22 (quantum-data 24eb4049).
(crypto items went live alone in stage-cus 06aad8f0f53a.)
plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('06aad8f0f53a'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1'); assert 'type_basis' not in e['schema']
e['schema'] = dict(e['schema'], type_basis='string')
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + (
    "; NULL type filled from the ticker's next typed snap of the same listing (same composite FIGI, else CIK), type_basis "
    "filled_next_snap (lookahead on the listing type only; navigator a500a93e); reused ticker -> UNKNOWN, type_basis none; typed -> snap"))
t = next(d for d in ds if d['name'] == 'total_returns_daily_v1')   # quantum-data 24eb4049
assert 'outages' not in (t.get('revisions') or {})
t['revisions'] = dict(t.get('revisions') or {}, **{'from': '2026-12-23', 'outages': [{'from': '2026-12-08', 'to': '2026-12-22', 'why':
    "store not rebuilt after source rows landed: entry modes [live] so the 07:10 catalog skipped it, and no cron built it; repaired by Job "
    "qd-tr-build-s3b, 12-22 18:02Z (sackio/quantum-feed@ad6e9ed3c)"}]})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
