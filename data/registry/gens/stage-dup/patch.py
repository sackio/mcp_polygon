#!/usr/bin/env python3
"""stage-dup: duplicate_of on registry copies of Massive endpoints the mediated door serves as of t (Ben #quantum-navigator 21:42Z
12-11, ask quantum-navigator/a0av; quantum-navigator ASSIGN p0ol widened 21:43Z). Serving field only (quantum-feed 7a8a4eb75): no
entry_sha256 moves. One-day check 2026-12-09, door rows from rest_proxy's own serve code (ref_pit / stock_aggs) at clock 12-10 00:00 ET:
  splits                    snapshot 12-09T1710: 14 rows = door 14, 0 only-in-copy
  stock_splits_calendar_v1  14 = door 14, 0 only-in-copy
  etf_dividends_proxyset    last capture 2026-10-05: 0 rows for 12-09 vs door 440 (copy holds nothing the door cannot serve; stale)
  stock_day_aggs_unadj      store ends ~2026-11-20: 0 rows for 12-09 (also at clock 12-11) vs door 12,673
NOT marked: dividends_all (14 rows the door lacks: mutual-fund tickers DMCVX, DMCYX, DRTCX...), financials_bulk_v1 (vendor-restated
values; the door serves as-filed fundamentals_pit_v1), every entry the door reads to serve (its store), every endpoint the door does
not serve (Benzinga, treasury, conditions, ticker events/details, option OI snapshot). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
C = 'one-day check 2026-12-09 at clock 2026-12-10T05:00Z (gens/stage-dup/patch.py): '
DUP = {'splits': {'endpoint': '/v3/reference/splits', 'params': {'execution_date': '{date}'}, 'checked': C + 'copy 14 = door 14, 0 only in copy'},
       'stock_splits_calendar_v1': {'endpoint': '/v3/reference/splits', 'params': {'execution_date': '{date}'}, 'checked': C + 'copy 14 = door 14, 0 only in copy'},
       'etf_dividends_proxyset': {'endpoint': '/v3/reference/dividends', 'params': {'ticker': '{ticker}'}, 'checked': C + 'copy 0 (last capture 2026-10-05), door 440, 0 only in copy'},
       'stock_day_aggs_unadj': {'endpoint': '/v2/aggs/grouped/locale/us/market/stocks/{date}', 'params': {'adjusted': 'false'}, 'checked': C + 'copy 0 (store ends ~2026-11-20), door 12,673, 0 only in copy'}}
for d in ds:
    if d['name'] in DUP: d['duplicate_of'] = DUP[d['name']]
assert sum('duplicate_of' in d for d in ds) == len(DUP)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
