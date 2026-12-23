#!/usr/bin/env python3
"""stage-ckr: ticker_sector_pit_v1 RESTATED for stage-ck's 7,604 backfill_next_snap rows in cik_ticker_monthend_pit_v1 (served from its
2026-12-23 07:30 ET build). Builder builders/cs_universe_sector_v1.py --restate -> gens/stage-ckr/out/ticker_sector_pit_v1.parquet
(sha 03d39b540e350686): 92,768 rows (live 92,471): 92,195 kept with no value changed, 276 removed (each a label start replaced by an
EARLIER start of the same ticker, cik and sic), 573 added (276 of those starts, 297 others incl. 138 delisted ends). No new ticker.
Without it the daily append-only build refuses (276 stored rows not in the new derivation). Producer text only; the file is swapped at
publish. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1')
assert 'RESTATED 2026-12-23' not in e['provenance']['producer']
e['provenance']['producer'] += (
    '. RESTATED 2026-12-23: cik_ticker_monthend_pit_v1 gained backfill_next_snap rows (stage-ck), so 276 label starts move earlier '
    '(same ticker, cik and sic) and 297 rows are added for months it did not hold before; no value changed on the other 92,195 rows')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
