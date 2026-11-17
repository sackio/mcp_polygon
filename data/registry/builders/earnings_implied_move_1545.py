"""Per US earnings event 2019+: options-implied move from the ATM straddle quoted ~15:45 ET on the session before the reaction session.
-> refdata/earnings_implied_move_1545.parquet (shards in refdata/_shards_earn_im1545/, one per quote date; resumable).
Events: earnings_events_pit_v14 (/mnt/s7bulk/tradedesk/overflow/fun-model/data/events_v14.parquet); quote session = last OPRA trading day <= asof_d
(asof_d = d for amc, d-1 for bmo/intraday/unknown); reaction session = next trading day after the quote session.
Prices: OPRA minute_aggs_v1 (trade bars, NOT quotes) and us_stocks_sip minute_aggs_v1 from /mnt/store/zpolygon (server5; NFS on barn).
Each leg / spot = close of its last minute bar starting before 15:45 ET that day; stale_* = that bar started >15 min before 15:45.
Expiry = first expiry >= reaction session with a call and a put traded at the same strike that day; strike = such strike nearest spot.
Root = ticker with '.' removed; adjusted roots (e.g. AAPL1) are not used. available_at = quote session 15:46 ET.
usage: earnings_implied_move_1545.py [--shard=i/n] | merge
"""
import os, sys, glob, numpy as np, pandas as pd, pyarrow.parquet as pq

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; SH = R + '_shards_earn_im1545/'
EV = '/mnt/s7bulk/tradedesk/overflow/fun-model/data/events_v14.parquet'
OQ = '/mnt/store/zpolygon/us_options_opra/minute_aggs_v1/'; SQ = '/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/'
OUT = R + 'earnings_implied_move_1545.parquet'


def path(q, d): return f'{q}{d:%Y}/{d:%m}/{d:%Y-%m-%d}.parquet'


def last_bar(t, cut):
    t = t[t.window_start < cut]
    return t.sort_values('window_start').drop_duplicates('ticker', keep='last')


def one(day, evs, nxt):
    cut = pd.Timestamp(f'{day:%Y-%m-%d} 15:45', tz='America/New_York').value
    roots = sorted(set(evs.root))
    s = pq.read_table(path(SQ, day), columns=['ticker', 'close', 'window_start'], filters=[('ticker', 'in', sorted(set(evs.ticker)))]).to_pandas()
    s = last_bar(s, cut).set_index('ticker')
    o = pq.read_table(path(OQ, day), columns=['ticker', 'close', 'window_start']).to_pandas()
    x = o.ticker.str.extract(r'^O:([A-Z]+)(\d{6})([CP])(\d{8})$')
    o = o.assign(root=x[0], exp=x[1], cp=x[2], k=pd.to_numeric(x[3]) / 1000)
    o = last_bar(o[o.root.isin(roots)], cut)
    o['exp'] = pd.to_datetime(o.exp, format='%y%m%d')
    c = o[o.cp == 'C'].set_index(['root', 'exp', 'k']); p = o[o.cp == 'P'].set_index(['root', 'exp', 'k'])
    pr = c[['ticker', 'close', 'window_start']].join(p[['ticker', 'close', 'window_start']], how='inner', lsuffix='_c', rsuffix='_p').reset_index()
    pr = pr[pr.exp >= nxt]
    rows = []
    for ev in evs.itertuples():
        base = dict(eid=ev.eid, ticker=ev.ticker, d=ev.d, session=ev.session, quote_date=day, reaction_date=nxt)
        if ev.ticker not in s.index:
            rows.append(base); continue
        sp = s.loc[ev.ticker]; base.update(spot=sp.close, spot_bar_ts=pd.Timestamp(sp.window_start, tz='UTC'))
        q = pr[pr.root == ev.root]
        if q.empty:
            rows.append(base); continue
        q = q[q.exp == q.exp.min()]
        b = q.iloc[(q.k - sp.close).abs().argsort().iloc[0]]
        st = b.close_c + b.close_p
        base.update(expiry=b.exp, strike=b.k, call_ticker=b.ticker_c, put_ticker=b.ticker_p, call_close=b.close_c, put_close=b.close_p,
                    call_bar_ts=pd.Timestamp(b.window_start_c, tz='UTC'), put_bar_ts=pd.Timestamp(b.window_start_p, tz='UTC'),
                    straddle=st, implied_move_pct=st / sp.close, k_dist_pct=b.k / sp.close - 1, dte=(b.exp - day).days, n_strikes_pair=len(q))
        rows.append(base)
    r = pd.DataFrame(rows)
    stale = pd.Timedelta(minutes=15).value
    for leg in ['call', 'put', 'spot']:
        col = f'{leg}_bar_ts'
        if col in r:
            age = cut - r[col].map(lambda v: v.value if pd.notna(v) else np.nan)
            r[f'stale_{leg}'] = (age > stale).astype('boolean').mask(age.isna())  # null when the leg is missing
    r['available_at'] = pd.Timestamp(f'{day:%Y-%m-%d} 15:46', tz='America/New_York').tz_convert('UTC')
    return r


def main():
    os.makedirs(SH, exist_ok=True)
    if sys.argv[1:] == ['merge']:
        d = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(SH + '*.parquet'))], ignore_index=True).sort_values(['quote_date', 'ticker'])
        d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
        print('merged', len(d), d.ticker.nunique(), 'priced', d.implied_move_pct.notna().sum(), d.quote_date.min(), d.quote_date.max()); return
    sh = [a for a in sys.argv[1:] if a.startswith('--shard')]
    i, n = map(int, sh[0].split('=')[1].split('/')) if sh else (0, 1)
    days = pd.DatetimeIndex(sorted(pd.Timestamp(os.path.basename(p)[:10]) for p in glob.glob(OQ + '20[12]*/*/*.parquet')))
    e = pd.read_parquet(EV, columns=['eid', 'ticker', 'd', 'session', 'asof_d'])
    e['d'] = pd.to_datetime(e.d); e = e[(e.d >= '2019-01-01') & e.ticker.notna()]
    e['root'] = e.ticker.str.replace('.', '', regex=False)
    k = days.searchsorted(pd.to_datetime(e.asof_d), side='right') - 1  # last trading day <= asof_d
    e = e[(k >= 0) & (k + 1 < len(days))]; k = k[(k >= 0) & (k + 1 < len(days))]
    e['qd'] = days[k]; e['rd'] = days[k + 1]
    for j, (day, g) in enumerate(e.groupby('qd')):
        if j % n != i: continue
        p = SH + f'{day:%Y-%m-%d}.parquet'
        if os.path.exists(p): continue
        try: r = one(day, g, g.rd.iloc[0])
        except OSError as x: print('SKIP_UNREADABLE', day.date(), str(x)[:80], flush=True); continue
        r.to_parquet(p + '.tmp', index=False); os.replace(p + '.tmp', p)
        print(day.date(), len(g), int(r.get('implied_move_pct', pd.Series(dtype=float)).notna().sum()), flush=True)


main()
