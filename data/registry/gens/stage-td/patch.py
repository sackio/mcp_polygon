#!/usr/bin/env python3
"""stage-td (on 3733ba6507b7): new entry ticker_details_snapshot_v2 (quantum-data 881e9819, massive/p15e). plan:P20
ticker_details_snapshot is sha-pinned (quantum-reviewer@c26e58b: a new write needs a new entry), so its signed bytes (eebfd8f82de7)
stay live and the correction is a new entry. v2 = v1 with 2 of 13,832 rows refetched from /v3/reference/tickers/<T>?date=2026-09-30
(builders/ticker_details_snapshot_refetch.py, mcp_polygon@b3b94ab): TPC PFD cik 732717 (AT&T TpC, uppercased) -> CS cik 77543;
BCPC SP cik 14930 (Brunswick BCpC) -> CS cik 9326. Every other row, column and dtype equal to v1. sha 970ec7d81538.
PIT: v2 bytes were first written 2026-12-23T01:12:45Z, so every row's avail floor is that write (pit_from 2026-12-23), not v1's 10-05."""
import copy, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('3733ba6507b7'), live['generation']
ds = live['datasets']; byn = {d['name']: d for d in ds}
assert 'ticker_details_snapshot_v2' not in byn
v2 = copy.deepcopy(byn['ticker_details_snapshot']); v2['name'] = 'ticker_details_snapshot_v2'
W = '2026-12-23T01:12:45Z'
fl = v2['stamping']['avail_floor']; fl['values'] = {k: W for k in fl['values']}
v2['pit_from'] = '2026-12-23'
v2['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/ticker_details_snapshot_v2'}
v2['provenance'] = {'kind': 'fact', 'producer': 'ticker_details_snapshot (frozen 2026-10-05) with TPC and BCPC refetched as of 2026-09-30 by '
                    'mcp_polygon data/registry/builders/ticker_details_snapshot_refetch.py (b3b94ab); written 2026-12-23T01:12:45Z'}
ds.append(v2)
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
