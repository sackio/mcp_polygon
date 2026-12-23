#!/usr/bin/env python3
"""vx_futures_daily_v2 + vx_curve_daily_v2 (thread-tradedesk-22): VX futures back to launch, 2004-03-26+.
Pre-2013 rows from Cboe's CFE archive, one file per monthly contract: cdn.cboe.com/resources/futures/archive/volume-and-price/CFE_<M><YY>_VX.csv
(monthly contracts only; weeklies began 2015). Prices before 2007-03-26 were quoted at 10x VIX and are divided by 10 here (price_rescaled=True).
expiry = Wednesday 30 days before the 3rd Friday of the following month; the file's last trade date when it falls 1-3 days earlier (holiday shift).
Archive rows for trade_date < 2013-05-20, refdata/vx_futures_daily.parquet rows from 2013-05-20 (its 2013-01..05 settles are 0.00).
vx_curve_daily_v2 is built exactly like vx_curve_daily. Static archive: re-run after vx_futures_refresh.py to extend the tail;
--tail (the daily job vx_futures_daily, massive/p14t) takes the archive rows from the existing v2 instead of refetching them."""
import io, datetime as dt, urllib.request, urllib.error, pandas as pd
from concurrent.futures import ThreadPoolExecutor

D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
A = 'https://cdn.cboe.com/resources/futures/archive/volume-and-price/CFE_%s%02d_VX.csv'
MC = 'FGHJKMNQUVXZ'
RESCALE = pd.Timestamp('2007-03-26')


def get(k):
    m, y = k
    for _ in range(3):
        try:
            return k, urllib.request.urlopen(urllib.request.Request(A % (MC[m - 1], y % 100), headers={'User-Agent': 'Mozilla/5.0'}), timeout=60).read().decode()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404): return k, None
        except Exception: pass
    return k, None


def rule_expiry(m, y):
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    f = dt.date(ny, nm, 1); f += dt.timedelta(days=(4 - f.weekday()) % 7 + 14)  # 3rd Friday of next month
    return pd.Timestamp(f - dt.timedelta(days=30))


import sys
TAIL = '--tail' in sys.argv   # daily (massive/p14t): reuse v2's archive rows (static, pre-2013 contracts) instead of refetching ~130 CFE files
keys = [] if TAIL else [(m, y) for y in range(2004, 2015) for m in range(1, 13)]
with ThreadPoolExecutor(6) as ex: res = list(ex.map(get, keys))
rows, missing = [], []
for (m, y), t in res:
    if not t: missing.append(f'{MC[m - 1]}{y % 100:02d}'); continue
    # 2013+ archive files open with a disclaimer line; 2004-05 files carry a trailing comma on some rows
    L = t.splitlines(); L = [l.rstrip().rstrip(',') for l in L[next(i for i, l in enumerate(L) if l.startswith('Trade Date')):] if l.strip()]
    x = pd.read_csv(io.StringIO('\n'.join(L))); x.columns = [c.strip() for c in x.columns]
    x['trade_date'] = pd.to_datetime(x['Trade Date'], format='mixed')
    e, last = rule_expiry(m, y), x.trade_date.max()
    x['expiry'] = last if e - pd.Timedelta(days=3) <= last < e else max(e, last); rows.append(x)  # holiday shift (e.g. Mar 2014 -> Tue 03-18)
a = pd.read_parquet(D + 'vx_futures_daily_v2.parquet').query("source == 'cfe_archive'").drop(columns=['dte']) if TAIL else pd.concat(rows, ignore_index=True).rename(columns={'Futures': 'contract', 'Open': 'open', 'High': 'high', 'Low': 'low', 'Close': 'close', 'Settle': 'settle',
                                                       'Change': 'change', 'Total Volume': 'volume', 'EFP': 'efp', 'Open Interest': 'open_interest'})
if not TAIL:   # v2's archive rows are already rescaled and labeled
    a['price_rescaled'] = a.trade_date < RESCALE
    for c in ('open', 'high', 'low', 'close', 'settle', 'change'): a.loc[a.price_rescaled, c] = a.loc[a.price_rescaled, c] / 10
    a['is_monthly'] = True; a['source'] = 'cfe_archive'
cur = pd.read_parquet(D + 'vx_futures_daily.parquet'); cur['price_rescaled'] = False; cur['source'] = 'cfe_historical_data'
CUT = pd.Timestamp('2013-05-20')  # cdn historical_data settles are 0.00 before this (vx_curve_daily's own start); archive wins before, cdn from here on
cur = cur[(cur.trade_date >= CUT) & (cur.expiry != pd.Timestamp('2014-03-18'))]  # Mar 2014 stays on the archive's rows (label 'H (Mar 14)', a stored key)
a = a[(a.trade_date < CUT) | ~a.expiry.isin(cur.expiry)]  # + contracts cdn never had
out = pd.concat([a[[c for c in cur.columns if c != 'dte']], cur], ignore_index=True)
out['dte'] = (out.expiry - out.trade_date).dt.days
out = out.sort_values(['trade_date', 'expiry']).reset_index(drop=True)
out.to_parquet(D + 'vx_futures_daily_v2.parquet.part', index=False)
m = out[out.is_monthly & (out.settle > 0) & (out.expiry >= out.trade_date)].copy(); m['k'] = m.groupby('trade_date').cumcount() + 1
c = m[m.k <= 4].pivot(index='trade_date', columns='k', values='settle'); c.columns = [f'vx{k}' for k in c.columns]
e = m[m.k <= 4].pivot(index='trade_date', columns='k', values='expiry'); e.columns = [f'vx{k}_expiry' for k in e.columns]
c = c.join(e).reset_index(); c['roll_yield'] = (c.vx2 - c.vx1) / c.vx1
import os
os.replace(D + 'vx_futures_daily_v2.parquet.part', D + 'vx_futures_daily_v2.parquet')
c.to_parquet(D + 'vx_curve_daily_v2.parquet.part', index=False); os.replace(D + 'vx_curve_daily_v2.parquet.part', D + 'vx_curve_daily_v2.parquet')
print('archive_rows', len(a), 'missing', missing, 'rows', len(out), out.trade_date.min().date(), out.trade_date.max().date(),
      'curve', len(c), c.trade_date.min().date(), 'curve_nan_vx2', int(c.vx2.isna().sum()))
