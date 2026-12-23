#!/usr/bin/env python3
"""stage-ckt: ticker_sector_pit_v1 available_basis 'store_backfill_next_snap' (quantum-reviewer 989d7089, due the gen after stage-ckr).
Builder: gens/stage-ckt/cs_universe_sector_v1.py (copied over builders/ at publish; the live job runs builders/ until then), --restate ->
gens/stage-ckt/out/ticker_sector_pit_v1.parquet: 93,044 rows = the live 92,768 with no value changed but available_basis on 567,
plus 276 rows: the label starts stage-ckr moved earlier are kept as well, as 'store' rows. Dropping the 567 tagged rows gives the table
as it was before stage-ck (92,471 rows, equal in every column) plus 6 rows added since. Producer text only; file and builder are swapped at publish. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1')
assert 'RESTATED 2026-12-23' in e['provenance']['producer'] and 'store_backfill_next_snap' not in e['provenance']['producer']
e['provenance']['producer'] += (
    ". available_basis 'store_backfill_next_snap' marks a sector row that exists only because of a backfill_next_snap row of "
    "cik_ticker_monthend_pit_v1 (a label start, or a SIC change before an ordinary row confirms the cik); the label start an ordinary "
    "row gives is kept too, basis 'store', so dropping the marked rows gives the table built without backfilled mapping rows")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
