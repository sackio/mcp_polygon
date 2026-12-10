#!/usr/bin/env python3
"""universe:mkt:US for the evolver compiler cs_agg (thread-quantum-navigator-1 e4d83e75; Ben #quantum-navigator 14:55: evolver data needs go to quantum-data directly). Earlier: aliases the strategy-evolver compiler and qf-library resolve through the registry (quantum-navigator 17ddab8c + 21d82d49; Ben
#quantum-navigator 14:27: data words resolve to stores, never hard-coded in the library or compiler; memo 8adf009b; plan:P20).
Aliases only, all onto existing registered stores; no entry changes. cs_universe_v1 aliases held back (quantum-data/m2d: its input drops CIK-0000019481 rows). Patched onto the live gen."""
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
NEW = {
  'universe:mkt:US': {'dataset': 'security_type_monthend_pit_v1', 'col': 'active', 'event_col': None, 'ticker_col': 'ticker', 'filter': {'type': 'CS'}, 'note': 'member = active, among vendor type CS (US-listed common stock) as of the newest month-end snap visible at t; vendor coverage is thin before ~2010 (2,648 active CS at 2005-06-30)'},
}
NEW0 = {
  'asof:MACRO:treasury_1m': dict(TY, col='yield_1_month'),
  'asof:MACRO:y30': dict(TY, col='yield_30_year'),
  'asof:MACRO:vix3m_close': {'dataset': 'vix3m_daily_cboe', 'col': 'close', 'event_col': 'date', 'ticker_col': None},
  'asof:MACRO:putcall_total': {'dataset': 'cboe_putcall_daily', 'col': 'putCallRatio', 'event_col': 'date', 'ticker_col': None, 'filter': {'product': 'SUM OF ALL PRODUCTS'}},
  'asof:MACRO:cpi': AV('CPIAUCSL'), 'asof:MACRO:core_cpi': AV('CPILFESL'), 'asof:MACRO:pce': AV('PCEPI'), 'asof:MACRO:core_pce': AV('PCEPILFE'),
  'asof:MACRO:wti': AV('DCOILWTICO'), 'asof:MACRO:hy_oas': AV('BAMLH0A0HYM2'),
  'asof:MACRO:nfp': MS('PAYEMS', 'diff'), 'asof:MACRO:unemployment': MS('UNRATE', 'level'),
  'event:treasury_auction': {'dataset': 'treasury_auctions_pit_v1', 'col': 'result_ts', 'event_col': 'auction_date', 'ticker_col': None},
  'asof:NEWSSENTIMENT:None': NS, 'asof:NEWSSENTIMENT:news': NS,
  'asof:FUNDAMENTAL:inventory': FA('inventories'), 'asof:FUNDAMENTAL:cfo_ttm': FA('cfo_ttm'), 'asof:FUNDAMENTAL:capex_ttm': FA('capex_ttm'),
  'universe:grp:own_sector': {'dataset': 'ticker_sector_pit_v1', 'col': 'sic_division', 'event_col': None, 'ticker_col': 'ticker', 'note': 'the ticker\'s own SIC division as of t; ETFs: etf_stated_sector'},
  'universe:grp:own_industry': {'dataset': 'ticker_sector_pit_v1', 'col': 'sic_major_group', 'event_col': None, 'ticker_col': 'ticker'},
  'universe:grp:crypto_market': {'dataset': 'crypto_usd_daily_all_pit_v1', 'col': 'ticker', 'event_col': 'date', 'ticker_col': 'ticker', 'note': 'member = a USD crypto pair with a daily bar that date, visible at available_utc'},
  'weight:mcap': {'dataset': 'mcap_daily_pit_v1', 'col': 'mcap', 'event_col': 'date', 'ticker_col': 'ticker'},
}
for k, v in NEW.items():
    assert k not in al, k
    assert v['dataset'] in names, (k, v['dataset'])
    al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'aliases', len(al), '+', len(NEW)); print(open(f'{G}/entries_to_sign.tsv').read())
