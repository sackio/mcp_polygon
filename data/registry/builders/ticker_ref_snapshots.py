#!/usr/bin/env python3
"""ticker_ref_snapshots: the FULL Massive reference ticker list as of date D (/v3/reference/tickers?market=stocks&date=D, active true
and false), every row kept. cik_ticker_snapshots/ (cik_ticker_map.py) drops rows without a CIK, which is 1,771 of 5,560 active ETFs
on 2026-11-13 (measured 11-15): use THIS for type / ETF / levered-ETF questions, cik_ticker_snapshots only for CIK mapping.
Out: refdata/ticker_ref_snapshots/<D>.parquet: ticker, name, type, active, cik, composite_figi, share_class_figi, primary_exchange,
locale, currency_name, delisted_utc, last_updated_utc. Written once per date (an existing file is kept).
Read rule: for a decision on D use the newest file dated < D.
Usage: ticker_ref_snapshots.py [YYYY-MM-DD ...]   default: today (America/New_York) on weekdays"""
import datetime as dt, json, os, re, sys, time, urllib.request
from zoneinfo import ZoneInfo
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'; OD = R + 'data/refdata/ticker_ref_snapshots/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
C = ['ticker', 'name', 'type', 'active', 'cik', 'composite_figi', 'share_class_figi', 'primary_exchange', 'locale', 'currency_name',
     'delisted_utc', 'last_updated_utc']

def get(u):
    for i in range(5):
        try: return json.load(urllib.request.urlopen(u, timeout=60))
        except Exception:
            if i == 4: raise
            time.sleep(5 * (i + 1))

def snap(day):
    rows = []
    for act in ('true', 'false'):
        u = f'https://api.massive.com/v3/reference/tickers?market=stocks&active={act}&date={day}&limit=1000&apiKey={K}'
        while u:
            o = get(u); rows += o.get('results') or []
            u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
    d = pd.DataFrame(rows)
    for c in C:
        if c not in d: d[c] = None
    d = d[C].drop_duplicates('ticker', keep='first').reset_index(drop=True)
    d['active'] = d.active.astype(bool)
    for c in C:
        if c != 'active': d[c] = d[c].astype('string')
    return d

days = sys.argv[1:]
if not days:
    now = dt.datetime.now(ZoneInfo('America/New_York'))
    if now.weekday() >= 5: print('weekend: nothing to do'); raise SystemExit(0)
    days = [now.strftime('%Y-%m-%d')]
os.makedirs(OD, exist_ok=True)
for day in sorted(days):
    f = OD + day + '.parquet'
    if os.path.exists(f): print(day, 'exists'); continue
    s = snap(day); s.to_parquet(f + '.part', index=False); os.replace(f + '.part', f)
    a = s[s.active]
    print(day, 'rows', len(s), 'active', len(a), 'ETF/ETN/ETV', int(a.type.isin(['ETF', 'ETN', 'ETV']).sum()), 'no cik', int(a.cik.isna().sum()), flush=True)
