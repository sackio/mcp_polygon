#!/usr/bin/env python3
"""earnings_event_extended_hours_px: one row per Benzinga earnings event, with fixed clock-time prices around the print. Rebuilt 2026-11-14 by massive:
the original builder was never committed. Rules were inferred from the stored file and verified to reproduce stored rows exactly (see --verify).
Events: refdata/benzinga_earnings_full.parquet (any date_status), dedupe (ticker, asof_d). Announce times in regular hours (09:30 <= time < 16:00 ET)
are EXCLUDED. asof_d = event date if time >= 16:00 (after the close), else event date - 1 CALENDAR day (pre-market, and unknown time 00:00:00).
d0 = first trading day >= asof_d; d1 = next trading day after d0. Trap: a pre-market print on a Monday or after a holiday gets asof_d on a non-trading
day, so d0 is the REACTION day itself, not the prior session.
Columns, for X = D (d0) and N (d1), from server5 minute_aggs_v1 (UNADJUSTED, trade bars only for minutes with trades):
  X_px_HHMM = close of the last minute bar starting strictly before HH:MM ET that day (HHMM in 0925, 1600, 2000); X_px_HHMM_min = that bar's minute-of-day.
  X_m0930_* / X_m0935_* = open/close/volume of the 09:30 / 09:35 bar (NaN if no trade that minute). X_regclose = stock_day_aggs_unadj close.
Usage: earnings_event_extended_hours_px.py            append events with asof_d after the file's max whose d1 minute file exists (normal refresh)
       earnings_event_extended_hours_px.py --verify A B  recompute stored rows with asof_d in [A, B] and diff them (no write)"""
import os, sys, numpy as np, pandas as pd, pyarrow.dataset as ds
from multiprocessing import Pool
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; OUT = R + 'earnings_event_extended_hours_px.parquet'
L = '/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/'; ET = 'America/New_York'
CUT = {'0925': 565, '1600': 960, '2000': 1200}

def mfile(d): return f'{L}{d:%Y}/{d:%m}/{d:%Y-%m-%d}.parquet'

def day_feats(a):
    day, tick = a
    f = mfile(day)
    if not os.path.exists(f + '.manifest.json'): return None
    b = ds.dataset(f).to_table(filter=ds.field('ticker').isin(list(tick)), columns=['ticker', 'window_start', 'open', 'close', 'volume']).to_pandas()
    if b.empty: return None
    t = pd.to_datetime(b.window_start, unit='ns', utc=True).dt.tz_convert(ET); b['mi'] = t.dt.hour * 60 + t.dt.minute
    b = b.sort_values(['ticker', 'mi']); o = pd.DataFrame(index=pd.Index(sorted(b.ticker.unique()), name='ticker'))
    for k, c in CUT.items():
        z = b[b.mi < c].groupby('ticker').tail(1).set_index('ticker'); o[f'px_{k}'] = z.close; o[f'px_{k}_min'] = z.mi.astype(float)
    for k, c in (('m0930', 570), ('m0935', 575)):
        z = b[b.mi == c].set_index('ticker'); o[f'{k}_open'] = z.open; o[f'{k}_close'] = z.close; o[f'{k}_vol'] = z.volume
    o['day'] = day
    return o.reset_index()

def events(days):
    e = pd.read_parquet(R + 'benzinga_earnings_full.parquet', columns=['ticker', 'date', 'time']); e['date'] = pd.to_datetime(e.date)
    t = e.time.astype(str); mi = t.str[:2].astype(int) * 60 + t.str[3:5].astype(int)
    e = e[(mi < 570) | (mi >= 960)].copy(); e['asof_d'] = e.date - pd.to_timedelta((t[e.index] < '09:30:00').astype(int), unit='D')
    e = e[e.asof_d >= '2014-06-01'].drop_duplicates(['ticker', 'asof_d'])
    i = np.searchsorted(days, e.asof_d.values.astype('datetime64[ns]'), side='left'); ok = i + 1 < len(days)
    e = e[ok].copy(); i = i[ok]; e['d0'] = days[i]; e['d1'] = days[i + 1]
    return e[['ticker', 'asof_d', 'd0', 'd1']].reset_index(drop=True)

def build(ev, s):
    need = {}
    for r in ev.itertuples():
        for d in (r.d0, r.d1): need.setdefault(pd.Timestamp(d), set()).add(r.ticker)
    with Pool(4) as p: f = [x for x in p.map(day_feats, [(d, tuple(t)) for d, t in sorted(need.items())], chunksize=1) if x is not None]
    f = pd.concat(f, ignore_index=True) if f else pd.DataFrame(columns=['ticker', 'day'])
    rc = s.set_index(['ticker', 'date']).c
    o = ev.copy()
    cols = [f'px_{k}{x}' for k in CUT for x in ('', '_min')] + [f'{m}_{x}' for m in ('m0930', 'm0935') for x in ('open', 'close', 'vol')]
    for X, dc in (('D', 'd0'), ('N', 'd1')):
        g = o[['ticker', dc]].merge(f.rename(columns={'day': dc}), on=['ticker', dc], how='left')
        for c in cols: o[f'{X}_{c}'] = g[c].values if c in g else np.nan
        o[f'{X}_regclose'] = rc.reindex(list(zip(o.ticker, o[dc]))).values
    order = ['ticker', 'asof_d', 'd0', 'd1'] + [f'{X}_px_{k}{x}' for X in 'DN' for k in CUT for x in ('', '_min')] + ['D_regclose', 'N_regclose'] + \
            [f'{X}_{m}_{x}' for X in 'DN' for m in ('m0930', 'm0935') for x in ('open', 'close', 'vol')]
    return o[order]

if __name__ == '__main__':
    import pyarrow.compute as pc, pyarrow.parquet as pq   # 50M-row daily file: read only the date column, then only the rows needed (peak 5.4GB -> small)
    U = R + 'stock_day_aggs_unadj.parquet'
    days = np.array(sorted(pd.to_datetime(pc.unique(pq.read_table(U, columns=['date']).column('date')).to_pandas())), dtype='datetime64[ns]')
    ev = events(days); cur = pd.read_parquet(OUT)
    def sload(lo):
        s = pq.read_table(U, columns=['date', 'ticker', 'c'], filters=[('date', '>=', str(pd.Timestamp(lo).date()))]).to_pandas(); s['date'] = pd.to_datetime(s.date); return s
    s = sload(pd.Timestamp(sys.argv[2]) - pd.Timedelta(days=7) if sys.argv[1:2] == ['--verify'] else cur.asof_d.max() - pd.Timedelta(days=7))
    if sys.argv[1:2] == ['--verify']:
        a, b = pd.Timestamp(sys.argv[2]), pd.Timestamp(sys.argv[3])
        old = cur[(cur.asof_d >= a) & (cur.asof_d <= b)].reset_index(drop=True)
        new = build(old[['ticker', 'asof_d', 'd0', 'd1']], s)
        k = ['ticker', 'asof_d']; m = old.merge(new, on=k, suffixes=('', '_n'))
        print('stored', len(old), 'recomputed', len(new), 'joined', len(m))
        ev_k = set(zip(ev.ticker, ev.asof_d)); print('stored rows reproduced by the event rule:', np.mean([x in ev_k for x in zip(old.ticker, old.asof_d)]).round(4))
        for c in old.columns[2:]:
            x, y = m[c], m[c + '_n']
            bad = ~((x == y) | (x.isna() & y.isna()) | (np.isclose(pd.to_numeric(x, errors='coerce'), pd.to_numeric(y, errors='coerce'), rtol=1e-9, atol=1e-9) if x.dtype.kind == 'f' else False))
            if bad.any(): print('DIFF', c, int(bad.sum()), m.loc[bad, k + [c, c + '_n']].head(3).to_dict('records'))
        sys.exit()
    last_min = pd.Timestamp(days[-1])
    while not os.path.exists(mfile(last_min) + '.manifest.json'): last_min -= pd.Timedelta(days=1)
    ev = ev[(ev.asof_d > cur.asof_d.max()) & (ev.d1 <= last_min)]
    if ev.empty: print('nothing new; file ends', cur.asof_d.max().date(), 'minute lane ends', last_min.date()); sys.exit()
    new = build(ev, s)
    o = pd.concat([cur, new[cur.columns]], ignore_index=True)
    o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('earnings_event_extended_hours_px +', len(new), 'rows; asof_d', new.asof_d.min().date(), '..', new.asof_d.max().date(), '; total', len(o), '; minute lane ends', last_min.date())
