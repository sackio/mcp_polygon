#!/usr/bin/env python3
"""Needs-registry resolutions (quantum-navigator ASSIGN 12-10 88d7d334; Ben #quantum-navigator 15:12 "one registry of all the data
needed by any book or evolver ... stores for each"; plan:P20) + calendar:session:us_equity (thread-quantum-navigator-1 ecbd7200).
Aliases keyed by the needs-registry need name onto existing registered datasets; aliases only, no entry changes. Patched onto the live gen."""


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
SESS = A('us_equity_rth_sessions_v2', 'session_type', 'date', None, 'US equity RTH session per date (FULL|HALF_DAY|CLOSED|HOLIDAY); same row: holiday_name, half_day, open_ns, close_ns, open_min, close_min (minutes ET), pre_open/post_close minutes, tdow/tdtw/tdom/tdtm/tdoq/tdtq/tdoy/tdty')
NEW = {
  'ref:trading_calendar': SESS,
  'calendar:session:us_equity': SESS,
  'ref:borrow': A('ibkr_shortable_vintages', 'fee_rate', None, 'sym', 'IBKR shortable file vintages from 2026-10-23: fee_rate, rebate_rate, available (shares); Alpaca shortable/ETB flags are broker state, not a store'),
  'ref:ticker_types': A('security_type_monthend_pit_v1', 'type', None, 'ticker', 'vendor type code as of the newest month-end snap visible at t, from 2003-10; pre-2017 ETPs coded INDEX (see dataset traps)'),
  'macro:rates_yields': A('treasury_yields_daily', 'yield_3_month', 'date', None, 'other tenors: same dataset yield_1_month..yield_30_year (asof:MACRO:treasury_1m, y30); auctions: event:treasury_auction'),
  'sec:8k': A('sec_8k_item101_v2', 'items', None, 'tickers', '8-K/8-K/A by acceptance from 2021-12-30; items = item codes; tickers is a list'),
  'bz:earnings': A('earnings_calendar_pit_v1', 'report_date', None, 'ticker', 'announcement date + session (bmo/amc) as known at t; EPS actuals: benzinga_earnings_vintages_v1.actual_eps'),
  'ref:spread_cost': A('stock_spread_daily_v2', 'med_half_spread_bps', 'date', 'ticker', 'daily NBBO half-spread per ticker; also tw_half_spread_bps'),
  'macro:vix': A('vix_daily_cboe', 'close', 'date', None, 'also vix3m_daily_cboe, vix9d_daily_cboe'),
  'finra:short_volume': A('finra_short_volume_daily', 'short_volume', 'date', 'ticker', 'also exempt, total_volume'),
  'crypto:refdata': A('crypto_usd_daily_all_pit_v1', 'close', 'date', 'ticker', 'USD crypto pairs daily OHLCV'),
  'ref:dividends': A('dividends_pit_v1', 'cash_amount', 'ex_dividend_date', 'ticker', 'as knowable (knowable_at_utc) from 2004'),
  'finra:short_interest': A('finra_short_interest', 'short_interest', 'settlement_date', 'ticker', 'also days_to_cover, avg_daily_volume'),
  'sec:filing_events': A('sec_filing_events_v2', 'form', None, 'tickers', 'EDGAR filings by acceptanceDateTime from 2022-01-03; items, itemDescriptions on the row'),
  'sec:form4_insider': A('sec_insider_nonderiv', 'code', None, 'issuer_ticker', 'Form 4 non-derivative transactions by filed time; shares, price, acquired_disposed on the row'),
  'macro:econ_calendar': A('macro_surprise_alfred_v1', 'first_print', 'ref_date', None, 'release schedule (schedule_at) + first print per series/transform; filter series=<FRED id>'),
  'ref:related_companies': A('ticker_sector_pit_v1', 'sic', None, 'ticker', 'SIC per ticker as of t (CIK SIC from EDGAR); sic_major_group, sic_division on the row'),
}
for k, v in NEW.items():
    assert k not in al, k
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
