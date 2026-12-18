#!/usr/bin/env python3
"""zq_fed_funds_futures_v1: CBOT 30-day Fed Funds futures (ZQ) daily settlement per outright contract from Massive
GET /futures/v1/aggs/{ZQ<m><y>}?resolution=1session -> data/refdata/zq_fed_funds_futures_v1.parquet.
Columns: date (session_end_date, the trading date), contract (ZQZ6), contract_month (YYYY-MM), month_index (contract month minus the
month of date: 0 = current month, 1 = next ...), tenor ('m<month_index>', string: registry alias filters are strings), settle (settlement_price), implied_rate (100 - settle, %), open, high, low, close,
volume, available_at (UTC), stamp ('fetch' | 'rule'), fetched_at.
History on this account starts ~2024-12/2025-01 (ZQH4 and ZQH3 return nothing; ZQZ6 first bar 2025-01-09; measured 12-18): the
Futures plan carries ~2 years. A session with no trade has no bar, so no row (thin far months skip days).
Stamping: a session's row is written only once settlement_price is present. Written before D+1 06:00 ET -> available_at = fetch time
(stamp 'fetch'); history -> rule D+1 06:00 ET (stamp 'rule'): this builder's own CronJob (massive-zq-fed-funds-futures, 05:30 ET
Tue-Sat, ~8 min at the paced call rate) lands before it, so the rule never precedes our live serve; CBOT settles ZQ at the 14:00 CT close. Append-only, first write kept.
Key: MASSIVE_/POLYGON_API_KEY in this repo's .env (never printed). Last line starts 'zq_fed_funds_futures_v1'."""
import os, re, sys, time, datetime as dt, requests, pandas as pd
from zoneinfo import ZoneInfo
R = '/mnt/nas/data/code/forks/mcp_polygon/'
sys.path.insert(0, R + 'data/registry/builders'); import _atomic  # noqa: F401
OUT = R + 'data/refdata/zq_fed_funds_futures_v1.parquet'
KEY = re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)', open(R + '.env').read(), re.M).group(1)
ET = ZoneInfo('America/New_York')
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY
CODES = 'FGHJKMNQUVXZ'; FIRST = (2024, 1)


def get(url, params=None):
    last = None
    for k in range(6):
        try:
            r = S.get(url, params=params, timeout=60)
            if r.status_code == 200: return r.json()
            if r.status_code in (429, 500, 502, 503, 504): last = f'HTTP {r.status_code} {r.text[:150]}'; time.sleep(min(60, 5 * 2 ** k)); continue
            raise SystemExit(f'zq_fed_funds_futures_v1 ERR HTTP {r.status_code} {r.text[:200]}')
        except requests.RequestException as e: last = repr(e)[:200]; time.sleep(2 ** k); continue
        last = f'HTTP {r.status_code} {r.text[:200]}'
    raise SystemExit(f'zq_fed_funds_futures_v1 ERR retries exhausted {url} {params} {last}')


now = pd.Timestamp.now(tz='UTC'); today = now.tz_convert(ET)
old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame()
have = set(zip(old.date, old.contract)) if len(old) else set()
start = (pd.Timestamp(old.date.max()) - pd.Timedelta(days=10)).strftime('%Y-%m-%d') if len(old) else '2017-01-01'
months = [(y, m) for y in range(FIRST[0], today.year + 4) for m in range(1, 13)
          if (y, m) >= FIRST and (y * 12 + m) <= today.year * 12 + today.month + 36]
rows = []
for y, m in ([] if os.environ.get('ZQ_NOFETCH') else months):
    if len(old) and (y * 12 + m) < today.year * 12 + today.month - 1: continue          # expired contracts: history already held
    tk = f'ZQ{CODES[m - 1]}{y % 10}'; time.sleep(13)   # Futures plan per-minute cap: 429 after ~10 quick calls (measured 12-18)
    j = get(f'https://api.massive.com/futures/v1/aggs/{tk}', {'resolution': '1session', 'window_start.gte': start, 'limit': 5000, 'sort': 'window_start.asc'})
    res = j.get('results') or []
    while j.get('next_url'): j = get(j['next_url']); res += j.get('results') or []
    t = pd.Timestamp.now(tz='UTC')
    for b in res:
        d = b['session_end_date']
        if b.get('settlement_price') is None or (d, tk) in have: continue
        if not (abs(int(d[:4]) - y) <= 5): continue                                     # one-digit year: keep the decade we asked for
        D1 = pd.Timestamp(d).tz_localize(ET) + pd.Timedelta(hours=30)                    # D+1 06:00 ET
        live = t < D1
        rows.append({'date': d, 'contract': tk, 'contract_month': f'{y}-{m:02d}',
                     'month_index': (y * 12 + m) - (int(d[:4]) * 12 + int(d[5:7])),
                     'settle': float(b['settlement_price']), 'implied_rate': round(100 - float(b['settlement_price']), 6),
                     'open': b.get('open'), 'high': b.get('high'), 'low': b.get('low'), 'close': b.get('close'), 'volume': b.get('volume'),
                     'available_at': t if live else D1.tz_convert('UTC'), 'stamp': 'fetch' if live else 'rule', 'fetched_at': t})
new = pd.DataFrame(rows)
retag = len(old) > 0 and ('tenor' not in old or (old['tenor'] != 'm' + old['month_index'].astype(str)).any())
if len(new) or retag:
    out = pd.concat([old, new], ignore_index=True) if len(old) else new
    out = out.drop_duplicates(['date', 'contract'], keep='first').sort_values(['date', 'month_index']).reset_index(drop=True)
    for c in ('available_at', 'fetched_at'): out[c] = pd.to_datetime(out[c], utc=True).astype('datetime64[us, UTC]')
    for c in ('open', 'high', 'low', 'close', 'settle', 'implied_rate'): out[c] = out[c].astype('float64')
    out['volume'] = out['volume'].fillna(0).astype('int64'); out['month_index'] = out['month_index'].astype('int64')
    out['tenor'] = 'm' + out['month_index'].astype(str)
    out.to_parquet(OUT, index=False)
else: out = old
n = len(out)
print(f'zq_fed_funds_futures_v1 {n} rows new={len(new)} retag={bool(retag)} contracts={out.contract.nunique() if n else 0} '
      f'{out.date.min() if n else "-"}..{out.date.max() if n else "-"}')
