#!/usr/bin/env python3
"""nyse_mcap_breakpoints_pit_v1: monthly NYSE common-stock market-cap breakpoints (10th..90th percentile), point in time.
thread-quantum-navigator-5 ASSIGN 12-22 (factors P38-P42 screen cap bands against them; Ben #quantum-navigator 18:47-18:49), approved
2fc79ae6. quantum-data/p1ph. plan:P20

Members of month M: the vendor's month-end listing snapshot (ticker_snapshots_monthend, snap = M's last day) rows with
primary_exchange XNYS and type CS. A ticker is one member (share classes count separately; no CRSP-style company merge).
Market cap: mcap_daily_pit_v1 (the first version of each (ticker, date)) on the last session on or before the snap date.
Out (key [month_end]): month_end, n_firms, p10 p20 p30 p40 p50 p60 p70 p80 p90 (USD, linear interpolation), available_at =
max(the snap's available_at, the newest visible_at of the mcap rows used), inputs_visible_at = the same.
Before the file replaces the last one, early_months() reads it back and recomputes from the input files: no month may be available
before the newest visible_at (the time the store serves a row) of the mcap rows it is built from; one such month refuses the build
(quantum-navigator 0fd5a117). --plant-early moves one month 1 ns under that bound: the run must end REFUSED, exit 4.
--append (the monthly CronJob qd-nyse-mcap-breakpoints): every month already in the out-dir file stays as it is, only later months are
added. The last finished month is added once its listing snapshot is in and at least 90% of the previous month's n_firms have a market
cap; until then the run changes nothing and prints WAITING (exit 0), or exits 5 from the 9th of the month on. early_months() still
checks every month, old ones included.
Usage: nyse_mcap_breakpoints_pit_v1.py [--asof DIR] [--refdata DIR] [--append [--today YYYY-MM-DD]] [--plant-early] --out-dir DIR"""
import argparse, os, sys, duckdb, pandas as pd

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof')
ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata')
ap.add_argument('--out-dir', required=True); ap.add_argument('--plant-early', action='store_true')
ap.add_argument('--append', action='store_true'); ap.add_argument('--today', default=None); a = ap.parse_args()
SENTINEL = 4_000_000_000_000_000_000
Q = [10, 20, 30, 40, 50, 60, 70, 80, 90]


def early_months(path):
    """(months checked, [(month_end, available_at ns, newest visible_at ns)] of the months available too early). Own SQL over the files."""
    c = duckdb.connect(); c.execute("set threads=2; set memory_limit='4GB'")
    c.execute(f"""create table j as with b as (select month_end::date me, session::date d, epoch_ns(available_at) av from read_parquet('{path}')),
      t as (select distinct snap::date me, ticker from read_parquet('{a.refdata}/ticker_snapshots_monthend.parquet') where primary_exchange = 'XNYS' and type = 'CS'),
      v as (select ticker, date::date d, min(visible_at) va from read_parquet('{a.asof}/mcap_daily_pit_v1/versions.parquet')
            where visible_at < {SENTINEL} and mcap > 0 and date::date in (select d from b) group by 1, 2)
      select b.me, any_value(b.av) av, max(v.va) va from b join t using(me) join v on v.ticker = t.ticker and v.d = b.d group by b.me""")
    return c.execute("select count(*) from j").fetchone()[0], c.execute("select me::varchar, av, va from j where av < va order by 1").fetchall()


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
if a.append:
    old = pd.read_parquet(out); today = pd.Timestamp(a.today or pd.Timestamp.now(tz='America/New_York').date())
    due = today.replace(day=1) - pd.Timedelta(days=1); new = B[(B.month_end > old.month_end.max()) & (B.month_end <= due)].sort_values('month_end')
    prev = int(old.sort_values('month_end').n_firms.iloc[-1]); keep = []
    for i, n in new.n_firms.items():
        if n < 0.9 * prev: print(f'{new.month_end[i].date()}: {n} firms with a market cap, under 90% of {prev}'); break
        keep.append(i); prev = n
    if old.month_end.max() < due and (not keep or new.month_end[keep[-1]] < due):
        print(f'WAITING: {due.date()} is not ready'); late = today.day >= 9
        if not keep: sys.exit(5 if late else 0)
    if not keep: print('nothing to add: newest month', old.month_end.max().date()); sys.exit(0)
    B = pd.concat([old, new.loc[keep].astype(old.dtypes.to_dict())[list(old.columns)]], ignore_index=True)
    print('months added', [str(new.month_end[i].date()) for i in keep])
if a.plant_early:
    i = len(B) - 1 if a.append else len(B) // 2; g = mem[mem.snap == B.month_end[i]].ticker
    B.loc[i, 'available_at'] = pd.Timestamp(int(m[(m.date == B.session[i]) & m.ticker.isin(g)].visible_at.max()) - 1, tz='UTC')
B.sort_values('month_end').reset_index(drop=True).to_parquet(out + '.part', index=False)
n, early = early_months(out + '.part')
if early or n != len(B):
    os.remove(out + '.part'); print(f'REFUSED: {len(early)} of {len(B)} months available before their newest mcap row, {n} checked: {early[:5]}'); sys.exit(4)
print('months checked', n, 'available too early', len(early))
os.replace(out + '.part', out)
print('nyse_mcap_breakpoints_pit_v1 rows', len(B), B.month_end.min(), B.month_end.max())
if a.append and B.month_end.max() < due and late: sys.exit(5)
