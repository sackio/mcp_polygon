#!/usr/bin/env python3
"""Serving-only gen (12-07, quantum-navigator 251021af ASSIGN): asof:FUNDAMENTAL:<name> aliases for the screen-store names
in v28q screen-unserved-fund.tsv (engine reads screen refs as that alias: one col, no filter/event_col; qnav f6e68363d).
Aliases are outside entry_sha256 -> no entry hash moves. Names with no faithful column (unit-scaled, forward-looking,
derived ratios with no column, ambiguous) are left unaliased and reported. Ratio units are FRACTIONS (0.037 = 3.7%).
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
FN = 'fundamentals_asfiled_v1 entity is cik; ticker via cik_ticker_monthend_pit_v1'
def A(ds_, col, note=None):
    assert col in by[ds_]['schema'], (ds_, col)
    a = {'dataset': ds_, 'col': col, 'event_col': None, 'ticker_col': None if by[ds_].get('entity_col') == 'cik' else 'ticker'}
    if note: a['note'] = note
    return a
RA, M, F, SI, BZ = 'ratios_pit_v1', 'mcap_daily_pit_v1', 'fundamentals_asfiled_v1', 'short_interest_pit_v1', 'benzinga_earnings_vintages_v1'
FR = 'fraction, not percent (0.037 = 3.7%)'
MAP = {
  RA: {'dividend_yield': ['div_yield', 'f_div_yield', 'f_dividend_yield'],
       'revenue_growth': ['rev_growth', 'f_revgrowth', 'fund_rev_growth', 'fund_revenue_growth'],
       'debt_to_equity': ['debt_eq', 'de_ratio', 'debt_equity', 'f_debt_to_equity', 'debt_to_eq', 'de', 'f_de'],
       'pe': ['pe_ratio', 'f_pe', 'fund_pe', 'trailing_pe', 'pe_ttm', 'pe_val'],
       'roe': ['f_roe'], 'eps_growth': ['fund_eps_growth'], 'ps': ['price_to_sales'], 'book_to_market': ['btm'],
       'dividend_cash': ['div_cash'],
       'short_interest_pct_float': ['short_interest_pct', 'short_float_pct', 'short_pct_float', 'short_int_pct', 'short_float']},
  M: {'mcap': ['mkt_cap', 'f_marketcap', 'fund_marketcap', 'f_mcap', 'fund_mktcap', 'fund_mcap'],
      'float_shares_est': ['share_float', 'float_sh', 'free_float', 'free_float_shares'], 'shares': ['shares_out']},
  SI: {'short_interest': ['short_int'], 'days_to_cover': ['short_interest_ratio']},
  F: {'total_debt': ['fund_debt'], 'cash': ['fund_cash'], 'net_income_ttm': ['f_net_income_ttm'], 'net_income_q': ['f_net_income'],
      'ebitda_proxy_ttm': ['ebitda_ttm'], 'dividends_paid_ttm': ['div_paid_ttm']},
  BZ: {'actual_eps': ['eps_actual'], 'estimated_eps': ['eps_expected', 'eps_est'], 'eps_surprise': ['fund_eps_surprise'],
       'revenue_surprise': ['fund_revenue_surprise']}}
NEW = {}
for d_, cols in MAP.items():
    for col, names in cols.items():
        note = FN if d_ == F else (FR if col in ('dividend_yield', 'revenue_growth', 'eps_growth', 'roe', 'short_interest_pct_float') else None)
        for n in names:
            k = 'asof:FUNDAMENTAL:' + n; assert k not in al, k; NEW[k] = A(d_, col, note)
al.update(NEW)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases added', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
