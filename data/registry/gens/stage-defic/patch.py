#!/usr/bin/env python3
"""quantum-library q9p (a)+(c): event:deficiency_notice -> exchange_listing_notices_v2 (eventType=deficiency, status='deficiency notice'),
ticker-keyed on pit_ticker, visible per the dataset's own stamping (next XNYS session after filedDate, 16:00 ET). Aliases only. plan:P20"""


import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); names = {d['name'] for d in ds}
TY = {'dataset': 'treasury_yields_daily', 'event_col': 'date', 'ticker_col': None}
A = lambda ds_, col, ev=None, tk=None, note=None, **kw: dict({'dataset': ds_, 'col': col, 'event_col': ev, 'ticker_col': tk}, **({'note': note} if note else {}), **kw)
NEW = {
  'event:deficiency_notice': A('exchange_listing_notices_v2', 'status', 'filedDate', 'pit_ticker', 'exchange continued-listing deficiency notices (8-K Item 3.01), one row per notice, 2005+; visible the next XNYS session after filedDate at 16:00 ET', filter={'eventType': 'deficiency', 'status': 'deficiency notice'}),
  'event:congress_trade': A('congress_trades_v2', 'type', 'available_at', 'ticker', 'Congress PTR trade rows, one per transaction; event time available_at = later of the filing going public (congress_ptr_public_v1 stamp) and our capture (massive 0947cad9); store pit_from 2026-10-18'),
}
for k, v in NEW.items():
    if k in al: continue
    d = next(x for x in ds if x['name'] == v['dataset']); cols = set(d['schema'])
    for c in ('col', 'event_col', 'ticker_col'):
        assert v[c] is None or v[c] in cols, (k, c, v[c])
    al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(al), '+', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
