#!/usr/bin/env python3
"""Signed gen (12-07, quantum-data 30eae4e3 from sevo feed-refused.tsv): asof:FUNDAMENTAL aliases move to PIT stores
(mcap_daily_pit_v1, short_interest_pit_v1, fundamentals_asfiled_v1; aliases are outside entry_sha256) and as_known_from
(signed) on mcap_daily_pit_v1 20100104, short_interest_pit_v1 20171229, fundamentals_asfiled_v1 20150110,
benzinga_earnings_vintages_v1 20261115. fundamentals_asfiled_v1 entity is cik (ticker via cik_ticker_monthend_pit_v1).
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
AKF = {'mcap_daily_pit_v1': '20100104', 'short_interest_pit_v1': '20171229', 'fundamentals_asfiled_v1': '20150110', 'benzinga_earnings_vintages_v1': '20261115'}
for n, v in AKF.items(): by[n]['as_known_from'] = v
def A(ds_, col, note=None):
    assert col in by[ds_]['schema'], (ds_, col)
    a = {'dataset': ds_, 'col': col, 'event_col': None, 'ticker_col': None if by[ds_].get('entity_col') == 'cik' else 'ticker'}
    if note: a['note'] = note
    return a
M = 'mcap_daily_pit_v1'; F = 'fundamentals_asfiled_v1'; FN = 'fundamentals_asfiled_v1 entity is cik; ticker via cik_ticker_monthend_pit_v1'
NEW = {'marketcap': A(M, 'mcap'), 'float': A(M, 'float_shares_est'), 'public_float': A(M, 'public_float_usd'), 'shares_outstanding': A(M, 'shares'),
       'short_interest': A('short_interest_pit_v1', 'short_interest')}
for c in ('cash', 'total_debt', 'dividends_paid_ttm', 'net_income_ttm', 'revenue_ttm', 'total_assets', 'total_liabilities'): NEW[c] = A(F, c, FN)
for k, c in {'total_equity': 'stockholders_equity', 'net_income': 'net_income_q', 'revenue': 'revenue_q', 'operating_income': 'operating_income_q',
             'operating_cash_flow': 'cfo_q', 'ebitda': 'ebitda_proxy_ttm', 'eps': 'eps_diluted_q'}.items(): NEW[k] = A(F, c, FN)
for k, a in NEW.items(): al['asof:FUNDAMENTAL:' + k] = a
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases set', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
