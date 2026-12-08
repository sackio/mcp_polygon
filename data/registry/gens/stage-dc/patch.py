#!/usr/bin/env python3
"""Serving-only gen (12-08, quantum-data b45961fb, massive/p0il): asof:FUNDAMENTAL:dividend_cash re-pointed from
ratios_pit_v1.dividend_cash (trailing per-share, a ratio input) to dividends_pit_v1.cash_amount on ex_dividend_date, so the
sevo leg reads the declared cash dividend as an event (tradedesk row 9100313 refused). Aliases are outside entry_sha256. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert al['asof:FUNDAMENTAL:dividend_cash']['dataset'] == 'ratios_pit_v1'
al['asof:FUNDAMENTAL:dividend_cash'] = {'dataset': 'dividends_pit_v1', 'col': 'cash_amount', 'event_col': 'ex_dividend_date', 'ticker_col': 'ticker'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
