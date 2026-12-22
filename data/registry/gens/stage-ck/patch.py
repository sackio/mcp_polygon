#!/usr/bin/env python3
"""stage-ck (on stage-ab ea4877e40802): cik_ticker_monthend_pit_v1 + 7,744 backfill_next_snap rows (quantum-data p13a ask).
File gens/stage-ck/out/cik_ticker_monthend_pit_v1.parquet sha c6ee79254e2c7634, 4,872,003 rows, 279 snaps (built on server1 12-22).
Builder: builders/monthend_fill.fill_next. A ticker with a bar in snap month m but absent from snap m gets the cik of the NEXT snap that lists it,
if the bar run is unbroken between and the cik is operating by m (8,968 candidates; kept 7,744; refused broken bar run 1,161; cik not operating 63).
Probe (gens/stage-ck/count_probe.py, server1): missing-cik counts live -> new: 2016-01-04 279 -> 257 of 4,591; 2020-01-02 223 -> 223 of 4,809;
2024-01-02 340 -> 340 of 5,330; 2026-12-01 687 -> 687 of 6,571. GOOGL now 2015-10-31..2016-09-30 cik 0001652044 (was absent before 2016-10-31). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('ea4877e40802'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'cik_ticker_monthend_pit_v1')
assert 'backfill_next_snap' not in e['provenance']['producer']
e['provenance']['producer'] += (
    ". available_basis 'backfill_next_snap' (7,744 rows, 2003-2026; builders/monthend_fill.fill_next): a ticker with a bar in snap month m "
    "but absent from the vendor's snap m listing takes the cik of the NEXT snap that lists it, only if its bar run is unbroken between the "
    "two and the cik is operating by m; cik_basis 'backfill_next_snap:<source basis>'. Stamped at snap m like the snap's own rows "
    "(snap+1d), so it is a RECORD of who held the ticker, not what the vendor listed then: drop available_basis backfill_next_snap "
    "to keep only as-listed rows. Refused: 1,161 broken bar runs, 63 cik not yet operating.")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
