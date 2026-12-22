#!/usr/bin/env python3
"""nyse_mcap_breakpoints_pit_v1: monthly NYSE common-stock market-cap breakpoints (10th..90th percentile), point in time.
thread-quantum-navigator-5 ASSIGN 12-22 (factors P38-P42 screen cap bands against them; Ben #quantum-navigator 18:47-18:49), approved
2fc79ae6. quantum-data/p1ph. plan:P20

Members of month M: the vendor's month-end listing snapshot (ticker_snapshots_monthend, snap = M's last day) rows with
primary_exchange XNYS and type CS. A ticker is one member (share classes count separately; no CRSP-style company merge).
Market cap: mcap_daily_pit_v1 (the first version of each (ticker, date)) on the last session on or before the snap date.
Out (key [month_end]): month_end, n_firms, p10 p20 p30 p40 p50 p60 p70 p80 p90 (USD, linear interpolation), available_at =
max(the snap's available_at, the newest visible_at of the mcap rows used), inputs_visible_at = the same.
Usage: nyse_mcap_breakpoints_pit_v1.py [--asof DIR] [--refdata DIR] [--out-dir DIR]"""
import argparse, os, pandas as pd

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof')
ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata')
ap.add_argument('--out-dir', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); a = ap.parse_args()
SENTINEL = 4_000_000_000_000_000_000
Q = [10, 20, 30, 40, 50, 60, 70, 80, 90]


def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')


def snap_available(sn):
    """The cik_ticker_monthend_pit_v1 rule (memo: modelled_snap+1d): a snap backfilled before fetched_at existed (fetched_at NaT) is
    the vendor's record of that date, available snap+1d 00:00 America/New_York; a snap fetched live is max(that, fetched_at)."""
    m = (pd.to_datetime(sn.snap).dt.normalize() + pd.Timedelta(days=1)).dt.tz_localize('America/New_York')
    f = pd.to_datetime(sn.fetched_at, utc=True)
    return ns(pd.concat([ns(m), ns(f.fillna(pd.Timestamp(0, tz='UTC')))], axis=1).max(axis=1))


sn = pd.read_parquet(os.path.join(a.refdata, 'ticker_snapshots_monthend.parquet'),
                     columns=['snap', 'ticker', 'type', 'primary_exchange', 'fetched_at'])
sn['snap_av'] = snap_available(sn); sn['snap'] = pd.to_datetime(sn.snap).dt.normalize()
snap_av = sn.groupby('snap').snap_av.max()
mem = sn[(sn.primary_exchange == 'XNYS') & (sn.type == 'CS')].drop_duplicates(['snap', 'ticker'])[['snap', 'ticker']]

m = pd.read_parquet(os.path.join(a.asof, 'mcap_daily_pit_v1', 'versions.parquet'), columns=['ticker', 'date', 'mcap', 'visible_at', 'seq'])
m['visible_at'] = ns(m.visible_at); m = m[(m.visible_at < SENTINEL) & m.mcap.notna() & (m.mcap > 0)]
m['date'] = pd.to_datetime(m.date).dt.normalize()
m = m.sort_values(['ticker', 'date', 'visible_at', 'seq']).drop_duplicates(['ticker', 'date'], keep='first')
sessions = pd.Series(sorted(m.date.unique()))
rows = []
for snap, g in mem.groupby('snap'):
    s = sessions[sessions <= snap]
    if s.empty or (snap - s.iloc[-1]).days > 7: continue
    d = s.iloc[-1]
    x = m[(m.date == d) & m.ticker.isin(g.ticker)]
    if len(x) < 50: continue
    av = max(int(snap_av[snap]), int(x.visible_at.max()))
    r = dict(month_end=snap, session=d, n_firms=len(x), available_at=av, inputs_visible_at=av)
    for q in Q: r[f'p{q}'] = float(x.mcap.quantile(q / 100))
    rows.append(r)
B = pd.DataFrame(rows)
for c in ('available_at', 'inputs_visible_at'): B[c] = pd.to_datetime(B[c], utc=True)
out = os.path.join(a.out_dir, 'nyse_mcap_breakpoints_pit_v1.parquet')
B.sort_values('month_end').reset_index(drop=True).to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('nyse_mcap_breakpoints_pit_v1 rows', len(B), B.month_end.min(), B.month_end.max())
