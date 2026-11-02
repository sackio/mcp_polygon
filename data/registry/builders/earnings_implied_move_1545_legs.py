"""earnings_implied_move_1545_legs: for every priced row of earnings_implied_move_1545, the call and put legs' bars on the reaction
session (day_n=1) and the next OPRA trading day (day_n=2) -> refdata/earnings_implied_move_1545_legs.parquet (long: one row per eid x leg x day_n).
bar1545_* = last minute bar starting before 15:45 ET that day (same rule as the parent build); bar1545_stale = it started >15 min before 15:45.
day_* = OPRA day_aggs bar (close = last trade of the day). NaN = no trade that day (absent bar, not zero). Trade bars only, no quotes.
Shards in refdata/_shards_earn_im1545_legs/, one per date; resumable.  usage: earnings_implied_move_1545_legs.py [--shard=i/n] | merge
"""
import os, sys, glob, pandas as pd, pyarrow.parquet as pq

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; SH = R + '_shards_earn_im1545_legs/'
IN = R + 'earnings_implied_move_1545.parquet'; OUT = R + 'earnings_implied_move_1545_legs.parquet'
OQ = '/mnt/store/zpolygon/us_options_opra/'


def path(lane, d): return f'{OQ}{lane}/{d:%Y}/{d:%m}/{d:%Y-%m-%d}.parquet'


def one(day, legs):
    tk = sorted(set(legs.opt_ticker))
    cut = pd.Timestamp(f'{day:%Y-%m-%d} 15:45', tz='America/New_York').value
    m = pq.read_table(path('minute_aggs_v1', day), columns=['ticker', 'close', 'volume', 'window_start'], filters=[('ticker', 'in', tk)]).to_pandas()
    m = m[m.window_start < cut].sort_values('window_start').drop_duplicates('ticker', keep='last').set_index('ticker')
    m.columns = ['bar1545_close', 'bar1545_volume', 'bar1545_ts']
    a = pq.read_table(path('day_aggs_v1', day), columns=['ticker', 'close', 'volume', 'transactions'], filters=[('ticker', 'in', tk)]).to_pandas()
    a = a.drop_duplicates('ticker', keep='last').set_index('ticker'); a.columns = ['day_close', 'day_volume', 'day_transactions']
    r = legs.join(m, on='opt_ticker').join(a, on='opt_ticker')
    r['bar1545_stale'] = ((cut - r.bar1545_ts) > pd.Timedelta(minutes=15).value).astype('boolean').mask(r.bar1545_ts.isna())
    r['bar1545_ts'] = pd.to_datetime(r.bar1545_ts, utc=True)
    r['available_at'] = pd.Timestamp(f'{day:%Y-%m-%d} 16:15', tz='America/New_York').tz_convert('UTC')  # day bar final after the close
    return r


def main():
    os.makedirs(SH, exist_ok=True)
    if sys.argv[1:] == ['merge']:
        d = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH + '*.parquet'))], ignore_index=True).sort_values(['eid', 'leg', 'day_n'])
        d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
        print('merged', len(d), 'eids', d.eid.nunique(), 'bar1545', round(d.bar1545_close.notna().mean(), 3), 'day', round(d.day_close.notna().mean(), 3),
              d.date.min(), d.date.max()); return
    sh = [a for a in sys.argv[1:] if a.startswith('--shard')]
    i, n = map(int, sh[0].split('=')[1].split('/')) if sh else (0, 1)
    days = pd.DatetimeIndex(sorted(pd.Timestamp(os.path.basename(p)[:10]) for p in glob.glob(OQ + 'minute_aggs_v1/20[12]*/*/*.parquet')))
    e = pd.read_parquet(IN, columns=['eid', 'reaction_date', 'call_ticker', 'put_ticker', 'implied_move_pct'])
    e = e[e.implied_move_pct.notna()]
    k = days.searchsorted(e.reaction_date)
    e['d2'] = [days[j + 1] if j + 1 < len(days) else pd.NaT for j in k]
    legs = pd.concat([e.assign(leg=lg, opt_ticker=e[lg + '_ticker'], day_n=dn, date=e[dc])
                      for lg in ('call', 'put') for dn, dc in ((1, 'reaction_date'), (2, 'd2'))], ignore_index=True)
    legs = legs.dropna(subset=['date'])[['eid', 'leg', 'opt_ticker', 'day_n', 'date']]
    for j, (day, g) in enumerate(legs.groupby('date')):
        if j % n != i: continue
        p = SH + f'{day:%Y-%m-%d}.parquet'
        if os.path.exists(p): continue
        try: r = one(day, g)
        except OSError as x: print('SKIP_UNREADABLE', day.date(), str(x)[:80], flush=True); continue
        r.to_parquet(p + '.tmp', index=False); os.replace(p + '.tmp', p)
        print(day.date(), len(g), int(r.bar1545_close.notna().sum()), flush=True)


main()
