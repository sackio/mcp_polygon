#!/usr/bin/env python3
"""stage-dv (on stage-rn 361d13e3e3ec): per-event dividend cash aliases -> dividends_pit_v1 (quantum-data ce37bc61; stage-al moved
event:dividend there, the cash aliases still named api_dividends, so the compiler refused 685 option strategies on
thread-quantum-navigator-1). asof:FUNDAMENTAL:div_cash stays on ratios_pit_v1.dividend_cash (a ratio, not per-event cash). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('361d13e3e3ec'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'dividends_pit_v1')
assert {'cash_amount', 'ex_dividend_date', 'ticker'} <= set(d['schema']) and d['stamping']['avail_col'] == 'knowable_at_utc'
new = {'dataset': 'dividends_pit_v1', 'col': 'cash_amount', 'event_col': 'ex_dividend_date', 'ticker_col': 'ticker',
       'known': 'ahead', 'note': 'visible at knowable_at_utc'}
for k in ('asof:FUNDAMENTAL:dividend_cash', 'ref:dividends'):
    assert al[k]['dataset'] == 'api_dividends', (k, al[k]); al[k] = dict(new)
assert al['asof:FUNDAMENTAL:div_cash']['dataset'] == 'ratios_pit_v1'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases changed 2'); print(open(f'{G}/entries_to_sign.tsv').read())
