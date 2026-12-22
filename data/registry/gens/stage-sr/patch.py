#!/usr/bin/env python3
"""stage-sr (on stage-sk e85cc35dc5fb): ticker_sector_pit_v1 RESTATED, active-only cik states (quantum-data cdaba46b; reported by
quantum-navigator.symphony, quantum-data/p1tc). Builder builders/cs_universe_sector_v1.py --restate (sackio/mcp_polygon@d951d7b), Job
massive-sector-sr -> gens/stage-sr/out/ticker_sector_pit_v1.parquet (sha 8abd3369f2314086): 92,471 rows (live 87,948): 70,666 kept,
21,805 added (20,028 sector_source delisted), 17,282 removed (labels that ran past a ticker's last active snap), 19,358 tickers.
Producer text only; the file is swapped at publish. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('e85cc35dc5fb'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1')
assert 'RESTATED 2026-12-22' not in e['provenance']['producer']
e['provenance']['producer'] += (
    '. RESTATED 2026-12-22 (quantum-data cdaba46b): the ticker -> cik states come from ACTIVE cik_ticker_monthend_pit_v1 rows only; '
    'the first inactive row after an active run writes a null-sector row (cik null, sector_source delisted) stamped by that row, so no '
    'label carries into a gap or a ticker reuse (GPRO: Gen-Probe SIC 3841 ends 2012-09-01, was carried to GoPro\'s 2014-07-01). '
    '+21,805 rows (20,028 delisted), -17,282 rows, 19,358 tickers changed')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
