#!/usr/bin/env python3
"""vx_futures_daily_pit_v1 (quantum-data 75b8bd5f, navigator 68c3038d): refdata/vx_futures_daily_v2.parquet, unchanged rows, plus
  available_at    = 08:35 America/New_York on the calendar day after trade_date, in UTC. MEASURED by quantum-reviewer (8fc0db50, 2026-12-23) from
                    Last-Modified on Cboe's files: a day's settles are posted 01:06-03:20 ET the next day (50 expired contracts); 08:35 is our
                    daily job. Never earlier than 03:30 ET. (17:00 ET on trade_date until 2026-12-23 was too early.)
  fetched_at      = when our copy of the row was written: the source file's mtime (v2 was written once, 2026-10-28 20:46 ET)
  available_basis = 'captured' when fetched_at <= trade_date 17:00 ET + 1 day, else 'backfill' (fetched later from Cboe's history files)
so a row read back from the store says whether we saw it on its day or pulled it afterwards. Every v2 row is backfill: v2 was
built in one pass on 2026-10-28 from the CFE archive and Cboe's historical data, and its last trade_date is 2026-10-27.
The registry entry's revisions.from is the capture start, so the door serves rows before it at their own available_at.
open_interest is the PRIOR session's (end-of-D OI posts D+1; quantum-reviewer 64013284); null on a contract's first row.
Key (trade_date, contract, expiry): a weekly and that month's monthly share one contract label. Identical duplicate rows are dropped.
--out-dir is required, no default (massive/m1n). plan:P20"""
import argparse, os, datetime as dt, pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument('--src', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/vx_futures_daily_v2.parquet')
ap.add_argument('--out-dir', required=True)
a = ap.parse_args()
d = pd.read_parquet(a.src)
fetched = pd.Timestamp(dt.datetime.fromtimestamp(os.stat(a.src).st_mtime, dt.timezone.utc))
out = os.path.join(a.out_dir, 'vx_futures_daily_pit_v1.parquet')
prev = pd.read_parquet(out) if os.path.exists(out) else None   # daily refresh (massive/p14t): rows already stored keep their fetched_at
close = (d.trade_date + pd.Timedelta(hours=17)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
d['available_at'] = (d.trade_date + pd.Timedelta(days=1, hours=8, minutes=35)).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype('datetime64[ns, UTC]')
d['fetched_at'] = pd.Series(fetched, index=d.index).astype('datetime64[ns, UTC]')  # ns: the store refuses us/ms read as ns
d['available_basis'] = (d.fetched_at <= close + pd.Timedelta(days=1)).map({True: 'captured', False: 'backfill'})
n0 = len(d); d = d.drop_duplicates(ignore_index=True)  # v2 holds 2 identical rows (weekly H Mar 2020, exp 03-25, on 02-27 and 02-28)
print('exact duplicate rows dropped', n0 - len(d))
K = ['trade_date', 'contract', 'expiry']  # contract labels repeat: a weekly and the monthly of one month share 'X (Nov 2026)'
assert not d.duplicated(K).any(), f'key {K} not unique'
# open_interest is end-of-D clearing OI, public on D+1 (quantum-reviewer 64013284): each row carries the contract's PREVIOUS session's
# figure, null on its first row, so nothing on a row was unknown at its stamp
d = d.sort_values(K, ignore_index=True)
d['open_interest'] = d.groupby(['contract', 'expiry']).open_interest.shift(1).astype('Int64')
if prev is not None:   # APPEND-ONLY: a stored row keeps its fetched_at/basis; a value Cboe changed since is reported, the new value kept
    m = d[K].merge(prev[K + ['fetched_at', 'available_basis']], on=K, how='left')
    old_ = m.fetched_at.notna().to_numpy()
    d.loc[old_, 'fetched_at'] = m.fetched_at[old_].astype('datetime64[ns, UTC]').to_numpy(); d.loc[old_, 'available_basis'] = m.available_basis[old_].to_numpy()
    lost = prev[K].merge(d[K], on=K, how='left', indicator=True); lost = int((lost._merge == 'left_only').sum())
    V = ['settle', 'close', 'volume', 'open_interest']
    c = prev[K + V].merge(d[K + V], on=K, suffixes=('_o', ''))
    chg = int(sum((~((c[v + '_o'] == c[v]) | (c[v + '_o'].isna() & c[v].isna()))).sum() for v in V))
    print('append-only: kept', int(old_.sum()), 'new', int((~old_).sum()), 'stored rows missing from source', lost, 'value changes', chg)
    assert lost == 0, f'{lost} stored rows absent from the source: refused'
# live capture (quantum-data f2983bcf, navigator-2 fa927eec, 12-22): a row first written by the daily refresh (fetched_at >= CAPTURE, the
# first run massive-vx-futures-daily-m1) is available when the refresh wrote it, so a replay never sees a settle before live did. basis
# captured when that is within a day of trade_date 17:00 ET, else fetched_late (the m1 run's catch-up rows 2026-10-28..12-19).
# Rows the m1 run caught up for trade_date < 2026-12-22 were published by CFE daily, and only our fetch was late. They take the
# backfill stamp (08:35 ET the day after trade_date, basis backfill) like the v2 rows (quantum-data 16a49b21, navigator-2 d3dc6efa).
CAPTURE = pd.Timestamp('2026-12-22T22:00:00Z'); LIVE_FROM = pd.Timestamp('2026-12-22')
late_catchup = (d.fetched_at >= CAPTURE) & (d.trade_date < LIVE_FROM)
d.loc[late_catchup, 'available_basis'] = 'backfill'
cap = (d.fetched_at >= CAPTURE) & (d.trade_date >= LIVE_FROM)
d['available_at'] = d.available_at.where(~cap, d.fetched_at).astype('datetime64[ns, UTC]')
d.loc[cap, 'available_basis'] = (d.fetched_at[cap] <= (d.trade_date[cap] + pd.Timedelta(hours=17)).dt.tz_localize('America/New_York').dt.tz_convert('UTC') + pd.Timedelta(days=1)).map({True: 'captured', False: 'fetched_late'})
os.makedirs(a.out_dir, exist_ok=True)
d.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('rows', len(d), 'fetched_at', fetched, d.available_basis.value_counts().to_dict(), d.trade_date.min().date(), d.trade_date.max().date())
