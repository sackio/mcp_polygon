#!/usr/bin/env python3
"""stage-sector2: ticker_sector_pit_v1 rebuilt on traded months that count distinct days (quantum-data cd338f39 bug, quantum-feed 30ad0f281) and the
reviewed fund-type exceptions of 2026-12-23 18:25 ET. No schema change. File: gens/stage-sector2/out. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'ticker_sector_pit_v1'); p = d['provenance']['producer']; assert '51,638 rows' in p and 'stage-sector2' not in p
d['provenance']['producer'] = p + (". REBUILT 2026-12-23 evening (gens/stage-sector2): traded days in (3) counted as distinct days, and 7 more tickers "
    "read as companies before a fund took the symbol: 51,662 rows, 24,767 tickers")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
