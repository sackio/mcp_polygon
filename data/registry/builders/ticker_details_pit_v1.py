#!/usr/bin/env python3
"""ticker_details_pit_v1: Massive /v3/reference/tickers/{t}?date=D (as-of ticker details) on as-of dates D = last trading day of
each month 2025-11..now plus EVERY trading day from 2026-11-03 to yesterday ET (k8s CronJob massive-ticker-details-pit 07:05 ET daily, after the 06:50 splits capture; quantum-navigator 12-01) plus the newest stock_spread_daily_v2 day, for that day's universe: stock_spread_daily_v2 tickers on D (top 1500 common stocks by prior-month dollar volume, PIT) plus every
active CS/ADRC in ticker_ref_snapshots/<D>.parquet (full list, incl. no-CIK rows) when that file exists. Replaces ticker_details_snapshot (10-05, look-ahead) for replays.
Tested 11-15: AAPL 2025-11-14 returns the then-current shares/market_cap (differs from today), FB 2021-06-01 resolves (META 404),
SIVB 2023-03-01 active=True. ~0.1 s/call.
Out: refdata/ticker_details_pit_v1.parquet, one row per (asof_date, ticker): asof_date, available_at = max(asof_date 17:30 ET,
fetched_at): the row is the vendor's answer at fetch time, fetched D+1..D+3 (quantum-reviewer d8060453 #8, 11-28), ticker, name, active, type, primary_exchange, market_cap, share_class_shares_outstanding,
weighted_shares_outstanding, sic_code, sic_description, total_employees, list_date, delisted_utc, cik, composite_figi, currency_name,
fetched_at. related_companies / description / branding are NOT fetched (no as-of source: look-ahead). Rebuilt in full each run (an
existing (asof_date, ticker) row is kept, never re-fetched, so earlier fetches stay as first seen). Usage: ticker_details_pit_v1.py"""
import json, os, re, time, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; OUT = D + 'ticker_details_pit_v1.parquet'
env = open('/mnt/nas/data/code/forks/mcp_polygon/.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
F = ['ticker', 'name', 'active', 'type', 'primary_exchange', 'market_cap', 'share_class_shares_outstanding', 'weighted_shares_outstanding',
     'sic_code', 'sic_description', 'total_employees', 'list_date', 'delisted_utc', 'cik', 'composite_figi', 'currency_name']

dates = sorted(pd.to_datetime(pd.read_parquet(D + 'stock_spread_daily_v2.parquet', columns=['date']).date.unique()))
dates = [d for d in dates if d >= pd.Timestamp('2025-11-01')]
s = pd.Series(dates, index=dates)
asof = set(s.groupby([s.index.year, s.index.month]).max().tolist()) | {dates[-1]}
# + EVERY trading day from DAILY_FROM through yesterday (ET), not only days stock_spread_daily_v2 has reached (it lags 2-4 days):
# quantum-navigator 12-01 (ATC 494ebdc4, plan:P20): renames/delists/listings between month-ends were invisible. A weekday counts as a
# trading day when Massive grouped daily aggs for it are non-empty (one call per date not yet in the output).
DAILY_FROM = pd.Timestamp('2026-11-03')
y = pd.Timestamp.now(tz='America/New_York').tz_localize(None).normalize() - pd.Timedelta(days=1)
have_dates = set(pd.to_datetime(pd.read_parquet(OUT, columns=['asof_date']).asof_date).unique()) if os.path.exists(OUT) else set()
for d in pd.bdate_range(DAILY_FROM, y):
    if d in have_dates or d in asof: asof.add(d); continue
    try: n = json.load(urllib.request.urlopen(f"https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{d:%Y-%m-%d}?apiKey={K}", timeout=60)).get('resultsCount') or 0
    except Exception as e: print('grouped check failed', d.date(), type(e).__name__, flush=True); continue
    if n > 0: asof.add(d)
asof = sorted(asof)
# universe on D: stock_spread_daily_v2 top 1500 on the newest spread date <= D (PIT: ranked on the prior month) ...
sp = pd.read_parquet(D + 'stock_spread_daily_v2.parquet', columns=['date', 'ticker'], filters=[('date', '>=', min(asof))])
sp['date'] = pd.to_datetime(sp.date); spd = sorted(sp.date.unique())
uni = []
for d in asof:
    b = [x for x in spd if x <= d]
    if b: uni.append(pd.DataFrame({'date': d, 'ticker': sp.ticker[sp.date == b[-1]].values}))
uni = pd.concat(uni, ignore_index=True)
# + every active common stock (CS/ADRC) in that date's full reference snapshot (cik_ticker_snapshots/<D>.parquet): short books need
# sic_code for small caps (thread-tradedesk-20 11-15). A date without a snapshot file keeps the top-1500 universe only.
sn = []
for d in asof:
    p = D + 'ticker_ref_snapshots/' + d.strftime('%Y-%m-%d') + '.parquet'
    if os.path.exists(p):
        x = pd.read_parquet(p, columns=['ticker', 'type', 'active']); x = x[x.active & x.type.isin(['CS', 'ADRC'])]
        sn.append(pd.DataFrame({'date': d, 'ticker': x.ticker.values}))
if sn: uni = pd.concat([uni] + sn, ignore_index=True).drop_duplicates(['date', 'ticker'])
old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame(columns=['asof_date', 'ticker'])
have = set(zip(pd.to_datetime(old.asof_date).dt.strftime('%Y-%m-%d'), old.ticker))
todo = [(d.strftime('%Y-%m-%d'), t) for d, t in zip(uni.date, uni.ticker) if (d.strftime('%Y-%m-%d'), t) not in have]
print('asof dates', len(asof), asof[0].date(), asof[-1].date(), 'pairs', len(uni), 'to fetch', len(todo), flush=True)

def get(dt):
    d, t = dt
    u = f'https://api.massive.com/v3/reference/tickers/{t}?date={d}&apiKey={K}'
    for i in range(4):
        try:
            r = json.load(urllib.request.urlopen(u, timeout=30)).get('results') or {}
            return dict({f: r.get(f) for f in F}, ticker=t, asof_date=d, status='ok')
        except urllib.error.HTTPError as e:
            if e.code == 404: return {'ticker': t, 'asof_date': d, 'status': 'not_found'}
            time.sleep(2 * (i + 1))
        except Exception: time.sleep(2 * (i + 1))
    return {'ticker': t, 'asof_date': d, 'status': 'error'}

with ThreadPoolExecutor(8) as ex: rows = list(ex.map(get, todo))
new = pd.DataFrame(rows)
if len(new):
    new['fetched_at'] = pd.Timestamp.now(tz='UTC')
    new = new[new.status != 'error']
o = pd.concat([old, new], ignore_index=True) if len(old) else new
o['asof_date'] = pd.to_datetime(o.asof_date)
close = (o.asof_date + pd.Timedelta(hours=17, minutes=30)).dt.tz_localize('America/New_York')
o['available_at'] = close.where(close >= o.fetched_at, pd.to_datetime(o.fetched_at, utc=True).dt.tz_convert('America/New_York'))   # max(D 17:30 ET, fetched_at): rows are fetched D+1..D+3, never on D (measured 11-28)
for c in ('share_class_shares_outstanding', 'weighted_shares_outstanding', 'market_cap', 'total_employees'): o[c] = pd.to_numeric(o[c], errors='coerce')
for c in ('ticker', 'name', 'type', 'primary_exchange', 'sic_code', 'sic_description', 'list_date', 'delisted_utc', 'cik', 'composite_figi', 'currency_name', 'status'):
    o[c] = o[c].astype('string')
o['active'] = o.active.astype('boolean')
o = o.sort_values(['asof_date', 'ticker']).reset_index(drop=True)
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('rows', len(o), 'by status', o.status.value_counts().to_dict(), 'errors dropped', sum(r['status'] == 'error' for r in rows), flush=True)
