#!/usr/bin/env python3
"""Evolver needs (thread-quantum-navigator-1 61af0cf7, QN ASSIGN 20:16Z; Ben #quantum-navigator 15:12 "a store for every need"; plan:P20):
aliases onto data already held -- ALFRED series (asof:MACRO:<name>), fundamentals_asfiled_v1 raw columns (asof:FUNDAMENTAL:<col>), short/borrow,
8-K items, the macro release calendar, Form 4. Ratios and derived metrics (gross_margin, FCF, ROIC, global liquidity, index transitions) are
computation: qf-library over these aliases, not stores. Aliases only, no entry changes. Patched onto the live gen."""


import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); names = {d['name'] for d in ds}
TY = {'dataset': 'treasury_yields_daily', 'event_col': 'date', 'ticker_col': None}
AV = lambda s: {'dataset': 'alfred_vintages_v1', 'col': 'value', 'event_col': 'date', 'ticker_col': None, 'filter': {'series': s}}
MS = lambda s, t: {'dataset': 'macro_surprise_alfred_v1', 'col': 'first_print', 'event_col': 'ref_date', 'ticker_col': None, 'filter': {'series': s, 'transform': t}}
FA = lambda c: {'dataset': 'fundamentals_asfiled_v1', 'col': c, 'event_col': None, 'ticker_col': None, 'note': 'fundamentals_asfiled_v1 entity is cik; ticker via cik_ticker_monthend_pit_v1'}
NS = {'dataset': 'benzinga_news_sentiment_daily', 'col': 'tone_tx', 'event_col': None, 'ticker_col': 'ticker', 'note': 'declared default NEWSSENTIMENT source (benzinga); no Polygon news-sentiment store exists'}
A = lambda ds_, col, ev=None, tk=None, note=None, **kw: dict({'dataset': ds_, 'col': col, 'event_col': ev, 'ticker_col': tk}, **({'note': note} if note else {}), **kw)
AV = lambda sid, note=None: A('alfred_vintages_v1', 'value', 'date', None, note or f'FRED {sid} as first published per vintage', filter={'series': sid})
FA = lambda c: A('fundamentals_asfiled_v1', c, None, None, 'fundamentals_asfiled_v1 entity is cik; ticker via cik_ticker_monthend_pit_v1')
M = {'m2': 'M2SL', 'm2v': 'M2V', 'walcl': 'WALCL', 'fed_balance_sheet': 'WALCL', 'fed_total_assets': 'WALCL', 'rrp': 'RRPONTSYD', 'tga_balance': 'WTREGEN',
     'sofr': 'SOFR', 'mortgage_30y': 'MORTGAGE30US', 'recession_probability': 'RECPROUSM156N', 'gdp_recession_prob_jh': 'JHDUSRGDPBR',
     'existing_home_sales': 'EXHOSLUSM495S', 'continuing_claims': 'CCSA', 'housing_starts': 'HOUST', 'building_permits': 'PERMIT',
     'durable_goods_orders': 'DGORDER', 'gdpdef': 'GDPDEF', 'u6_unemployment': 'U6RATE', 'gasoline_retail_price': 'GASREGW',
     'jolts_openings': 'JTSJOL', 'umich_sentiment': 'UMCSENT', 'industrial_production': 'INDPRO', 'capacity_utilization': 'TCU'}
NEW = {f'asof:MACRO:{k}': AV(v) for k, v in M.items()}
for c in ['gross_profit_ttm', 'revenue_ttm', 'cost_of_revenue_ttm', 'operating_income_ttm', 'net_income_ttm', 'interest_expense_ttm', 'income_tax_ttm',
          'assets_current', 'liabilities_current', 'total_assets', 'total_liabilities', 'total_debt', 'cash', 'stockholders_equity', 'shares_outstanding', 'dividends_paid_ttm']:
    NEW[f'asof:FUNDAMENTAL:{c}'] = FA(c)
NEW.update({
  'asof:FUNDAMENTAL:days_to_cover': A('finra_short_interest', 'days_to_cover', 'settlement_date', 'ticker', 'FINRA short interest per settlement date'),
  'asof:FUNDAMENTAL:short_interest': A('finra_short_interest', 'short_interest', 'settlement_date', 'ticker'),
  'asof:FUNDAMENTAL:short_volume': A('finra_short_volume_daily', 'short_volume', 'date', 'ticker'),
  'asof:FUNDAMENTAL:borrow_fee': A('ibkr_shortable_vintages', 'fee_rate', None, 'sym', 'IBKR shortable file from 2026-10-23 only'),
  'asof:FUNDAMENTAL:borrow_available': A('ibkr_shortable_vintages', 'available', None, 'sym', 'IBKR shortable file from 2026-10-23 only'),
  'asof:FUNDAMENTAL:insider': A('sec_insider_nonderiv', 'code', None, 'issuer_ticker', 'Form 4 non-derivative transactions (code P/S/A/M...); shares, price, acquired_disposed on the row'),
  'event:corporate_8k': A('sec_filing_events_v2', 'items', None, 'tickers', '8-K item codes by acceptance from 2022-01-03 (1.01 agreement, 2.01 M&A close, 8.01 other incl buybacks); also sec_8k_item101_v2', filter={'form': '8-K'}),
  'event:econ_release': A('macro_release_calendar_pit_v1', 'release_ts_utc', 'release_ts_utc', None, 'scheduled release times from 2015, filter release=<name>'),
})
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
