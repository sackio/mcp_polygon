#!/usr/bin/env python3
"""massive_futures_daily_v1: CME Group futures daily settlement per outright contract for a fixed product set, from Massive
GET /futures/v1/aggs/{<root><m><y>}?resolution=1session -> data/refdata/massive_futures_daily_v1.parquet.
Products (ROOTS below): equity index ES NQ RTY YM, Treasuries ZT ZF ZN ZB, FX 6E 6J 6B, energy CL NG, metals GC SI HG, crypto BTC ETH.
Contracts: the root's listed cycle months, contract month from 24 months back to FWD months ahead. History on this account is ~2 years
(the Futures plan; ESH6 first bar 2025-01-31, measured 12-18). A session with no trade has no bar, so no row.
Columns: date (session_end_date), root, contract (ESZ6), contract_month (YYYY-MM), nearby (1 = the earliest contract month with a row
that date for the root, 2 = next ...; fixed at first write), tenor ('c<nearby>', string: registry alias filters are strings), settle
(settlement_price), open, high, low, close, volume, available_at (UTC), stamp ('fetch' | 'rule'), fetched_at.
Stamping: a session's row is written only once settlement_price is present. Written before D+1 08:00 ET -> available_at = fetch time
(stamp 'fetch'); history -> rule D+1 08:00 ET (stamp 'rule'): this builder's CronJob (massive-futures-daily, 06:00 ET Tue-Sat, ~30 min
at the paced call rate, deadline 07:50 ET) lands before it, so the rule never precedes our live serve. Append-only, first write kept.
Pacing: one call per 13 s (the Futures plan per-minute cap: 429 after ~10 quick calls, measured 12-18); never run beside
zq_fed_funds_futures_v1 (05:30 ET), which shares the cap.
Key: MASSIVE_/POLYGON_API_KEY in this repo's .env (never printed). Last line starts 'massive_futures_daily_v1'."""
import os, re, sys, time, requests, pandas as pd
from zoneinfo import ZoneInfo
R = '/mnt/nas/data/code/forks/mcp_polygon/'
sys.path.insert(0, R + 'data/registry/builders'); import _atomic  # noqa: F401
OUT = R + 'data/refdata/massive_futures_daily_v1.parquet'
KEY = re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)', open(R + '.env').read(), re.M).group(1)
ET = ZoneInfo('America/New_York')
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY
CODES = 'FGHJKMNQUVXZ'
Q = 'HMUZ'
ROOTS = {'ES': (Q, 12), 'NQ': (Q, 12), 'RTY': (Q, 12), 'YM': (Q, 12), 'ZT': (Q, 9), 'ZF': (Q, 9), 'ZN': (Q, 9), 'ZB': (Q, 9),
         '6E': (Q, 12), '6J': (Q, 12), '6B': (Q, 12), 'CL': (CODES, 24), 'NG': (CODES, 24), 'GC': ('GJMQVZ', 12),
         'SI': ('HKNUZ', 12), 'HG': ('HKNUZ', 12), 'BTC': (CODES, 6), 'ETH': (CODES, 6)}
BACK = 24


def get(url, params=None):
    last = None
    for k in range(6):
        try:
            r = S.get(url, params=params, timeout=60)
            if r.status_code == 200: return r.json()
            if r.status_code in (429, 500, 502, 503, 504): last = f'HTTP {r.status_code} {r.text[:150]}'; time.sleep(min(60, 5 * 2 ** k)); continue
            raise SystemExit(f'massive_futures_daily_v1 ERR HTTP {r.status_code} {r.text[:200]}')
        except requests.RequestException as e: last = repr(e)[:200]; time.sleep(2 ** k); continue
    raise SystemExit(f'massive_futures_daily_v1 ERR retries exhausted {url} {params} {last}')


now = pd.Timestamp.now(tz='UTC'); today = now.tz_convert(ET); ym = today.year * 12 + today.month - 1
old = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame()
have = set(zip(old.date, old.contract)) if len(old) else set()
start = (pd.Timestamp(old.date.max()) - pd.Timedelta(days=10)).strftime('%Y-%m-%d') if len(old) else '2023-01-01'
only = set(filter(None, os.environ.get('FUT_ROOTS', '').split(',')))
rows = []
for root, (cyc, fwd) in ROOTS.items():
    if only and root not in only: continue
    for k in range(ym - BACK, ym + fwd + 1):
        y, m = divmod(k, 12); m += 1
        if CODES[m - 1] not in cyc: continue
        if len(old) and k < ym - 2: continue                                            # expired contracts: history already held
        tk = f'{root}{CODES[m - 1]}{y % 10}'; time.sleep(13)
        j = get(f'https://api.massive.com/futures/v1/aggs/{tk}', {'resolution': '1session', 'window_start.gte': start, 'limit': 5000, 'sort': 'window_start.asc'})
        res = j.get('results') or []
        while j.get('next_url'): time.sleep(13); j = get(j['next_url']); res += j.get('results') or []
        t = pd.Timestamp.now(tz='UTC')
        for b in res:
            d = b['session_end_date']
            if b.get('settlement_price') is None or (d, tk) in have: continue
            if not (abs(int(d[:4]) - y) <= 5): continue                                 # one-digit year: keep the decade we asked for
            D1 = pd.Timestamp(d).tz_localize(ET) + pd.Timedelta(hours=32)                # D+1 08:00 ET
            live = t < D1
            rows.append({'date': d, 'root': root, 'contract': tk, 'contract_month': f'{y}-{m:02d}',
                         'settle': float(b['settlement_price']), 'open': b.get('open'), 'high': b.get('high'), 'low': b.get('low'),
                         'close': b.get('close'), 'volume': b.get('volume'),
                         'available_at': t if live else D1.tz_convert('UTC'), 'stamp': 'fetch' if live else 'rule', 'fetched_at': t})
    print(f'progress {root} rows={len(rows)}', flush=True)
new = pd.DataFrame(rows)
if len(new):
    new = new.drop_duplicates(['date', 'contract'])
    # nearby: rank of contract_month among that (date, root)'s rows, old rows included; fixed at first write (old rows keep theirs)
    allr = pd.concat([old[['date', 'root', 'contract', 'contract_month']], new[['date', 'root', 'contract', 'contract_month']]]) if len(old) else new
    rk = allr.sort_values('contract_month').assign(nearby=lambda x: x.groupby(['date', 'root']).cumcount() + 1)
    new = new.merge(rk[['date', 'contract', 'nearby']], on=['date', 'contract'], how='left')
    out = pd.concat([old, new], ignore_index=True) if len(old) else new
    out = out.drop_duplicates(['date', 'contract'], keep='first').sort_values(['date', 'root', 'nearby']).reset_index(drop=True)
    for c in ('available_at', 'fetched_at'): out[c] = pd.to_datetime(out[c], utc=True).astype('datetime64[us, UTC]')
    for c in ('open', 'high', 'low', 'close', 'settle'): out[c] = out[c].astype('float64')
    out['volume'] = out['volume'].fillna(0).astype('int64'); out['nearby'] = out['nearby'].astype('int64')
    out['tenor'] = 'c' + out['nearby'].astype(str)
    out.to_parquet(OUT, index=False)
else: out = old
n = len(out)
print(f'massive_futures_daily_v1 {n} rows new={len(new)} roots={out.root.nunique() if n else 0} contracts={out.contract.nunique() if n else 0} '
      f'{out.date.min() if n else "-"}..{out.date.max() if n else "-"}')
