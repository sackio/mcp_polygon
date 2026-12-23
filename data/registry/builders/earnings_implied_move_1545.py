"""Per US earnings event 2019+: options-implied move from the ATM straddle quoted ~15:45 ET on the session before the reaction session.
-> refdata/earnings_implied_move_1545.parquet (shards in refdata/_shards_earn_im1545/, one per quote date; resumable).
Events: earnings_events_pit_v14 (/mnt/s7bulk/tradedesk/overflow/fun-model/data/events_v14.parquet); quote session = last OPRA trading day <= asof_d
(asof_d = d for amc, d-1 for bmo/intraday/unknown); reaction session = next trading day after the quote session.
Prices: OPRA minute_aggs_v1 (trade bars, NOT quotes) and us_stocks_sip minute_aggs_v1 from /mnt/store/zpolygon (server5; NFS on barn).
Each leg / spot = close of its last minute bar starting before 15:45 ET that day; stale_* = that bar started >15 min before 15:45.
Expiry = first expiry >= reaction session with a call and a put traded at the same strike that day; strike = such strike nearest spot.
Root = ticker with '.' removed; adjusted roots (e.g. AAPL1) are not used. available_at = quote session 15:46 ET.
usage: earnings_implied_move_1545.py [--shard=i/n] | merge

LIVE (12-23, quantum-data f735c224; CronJob massive-earnings-implied-move-1545, 12:45 and 15:45 ET weekdays): `live` appends the rows of the
reports due from today's close to before the next session's close, before they print.
Events: earnings_calendar_pit_v1, each ticker's newest visible row, date_status confirmed (10-26..12-21: 3,241 of 3,329 confirmed rows
reported that day, 1 of 1,765 projected). amc today, or any other session on the next trading day (dates between go with the next session).
Prices: the same rule on the same minute bars, from REST through rest_proxy: chain snapshot (contracts with volume today) for the expiry and
strike, minute bars before the cut for spot and both legs. On an early-close day the cut is 15 min before the close (12:45), and only that
run writes. session 'dmh' is written as 'intraday', the history's word. eid = a negative number from (ticker, d): these rows are not in
events_v14. available_at = when the file was really replaced (never before it). Stored rows are never changed: a (ticker, d) already
there is skipped, a changed stored row stops the run. Shard _shards_earn_im1545/live_<date>.parquet, so `merge` keeps live rows.
usage: earnings_implied_move_1545.py live [--dry] [--cut=HH:MM]   (--cut only with --dry)
"""
import os, sys, glob, time, hashlib, numpy as np, pandas as pd, pyarrow.parquet as pq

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


PROXY = os.environ.get('MASSIVE_PROXY', 'http://192.168.1.168:24402')


def get(path, **q):
    import requests
    for a in range(5):
        try:
            r = requests.get(path if path.startswith('http') else PROXY + path, params=q or None, timeout=30)
            if r.status_code == 429 or r.status_code >= 500: time.sleep(1.5 ** a); continue
            if r.status_code == 404: return {}
            r.raise_for_status(); return r.json()
        except (requests.ConnectionError, requests.Timeout): time.sleep(1.5 ** a)
    raise RuntimeError(f'{path}: no answer after 5 tries')


def rest_bar(tk, day, cut):
    """(close, window_start ns) of tk's last minute bar on `day` that starts before cut, or None."""
    lo = pd.Timestamp(f'{day:%Y-%m-%d} 04:00', tz='America/New_York').value // 10**6
    b = [x for x in get(f'/v2/aggs/ticker/{tk}/range/1/minute/{lo}/{cut // 10**6 - 1}', adjusted='false', sort='desc', limit=5).get('results') or [] if x['t'] * 10**6 < cut]
    return (b[0]['c'], b[0]['t'] * 10**6) if b else None


def rest_chain(tk, day, nxt):
    """Contracts of tk that traded on `day`: root, exp, cp, k, ticker (expiries from nxt; the near ones first, all if none pair)."""
    for hi in ({'expiration_date.lte': f'{nxt + pd.Timedelta(days=45):%Y-%m-%d}'}, {}):
        j, rows = get(f'/v3/snapshot/options/{tk}', limit=250, **{'expiration_date.gte': f'{nxt:%Y-%m-%d}'}, **hi), []
        while True:
            for x in j.get('results') or []:
                d = x.get('day') or {}
                if d.get('volume') and pd.Timestamp(d.get('last_updated') or 0, tz='UTC').tz_convert('America/New_York').date() == day.date():
                    rows.append(x['details']['ticker'])
            if not j.get('next_url'): break
            j = get(PROXY + '/' + j['next_url'].split('/', 3)[3])
        c = pd.DataFrame({'ticker': pd.Series(rows, dtype=object)}); x = c.ticker.str.extract(r'^O:([A-Z]+)(\d{6})([CP])(\d{8})$')
        c = c.assign(root=x[0], exp=pd.to_datetime(x[1], format='%y%m%d'), cp=x[2], k=pd.to_numeric(x[3]) / 1000)
        c = c[c.root == tk.replace('.', '')]; p = c[c.cp == 'C'].merge(c[c.cp == 'P'], on=['exp', 'k'], suffixes=('_c', '_p'))
        if len(p): return p
    return p


def live_one(ev, day, nxt, cut, chain=rest_chain):
    base = dict(eid=ev.eid, ticker=ev.ticker, d=ev.d, session=ev.session, quote_date=day, reaction_date=nxt)
    sp = rest_bar(ev.ticker, day, cut)
    if not sp: return base
    base.update(spot=sp[0], spot_bar_ts=pd.Timestamp(sp[1], tz='UTC')); p = chain(ev.ticker, day, nxt)
    for exp, q in p.groupby('exp'):   # ascending; a pair counts only when both legs have a bar before the cut
        for b in q.iloc[(q.k - sp[0]).abs().argsort(kind='stable')].itertuples():
            c = rest_bar(b.ticker_c, day, cut); u = c and rest_bar(b.ticker_p, day, cut)
            if not u: continue
            st = c[0] + u[0]
            return dict(base, expiry=exp, strike=b.k, call_ticker=b.ticker_c, put_ticker=b.ticker_p, call_close=c[0], put_close=u[0],
                        call_bar_ts=pd.Timestamp(c[1], tz='UTC'), put_bar_ts=pd.Timestamp(u[1], tz='UTC'), straddle=st,
                        implied_move_pct=st / sp[0], k_dist_pct=b.k / sp[0] - 1, dte=(exp - day).days, n_strikes_pair=len(q))
    return base


def due(day, nxt, asof):
    c = pd.read_parquet(R + 'earnings_calendar_pit_v1.parquet'); c['d'] = pd.to_datetime(c.report_date)
    c = c[(c.available_at <= asof) & (c.d >= day)].sort_values(['available_at', 'last_updated']).drop_duplicates('ticker', keep='last')
    c = c[(c.date_status == 'confirmed') & np.where(c.session == 'amc', (c.d >= day) & (c.d < nxt), (c.d > day) & (c.d <= nxt))].copy()
    c['session'] = c.session.replace('dmh', 'intraday')
    c['eid'] = [-(int(hashlib.sha1(f'{t}|{d:%Y-%m-%d}'.encode()).hexdigest()[:12], 16) + 1) for t, d in zip(c.ticker, c.d)]
    return c[['eid', 'ticker', 'd', 'session']].sort_values('ticker')


def live(dry, at):
    import exchange_calendars as xc
    from concurrent.futures import ThreadPoolExecutor
    cal = xc.get_calendar('XNYS'); now = pd.Timestamp.now(tz='America/New_York'); day = now.normalize().tz_localize(None)
    if not cal.is_session(day): print(day.date(), 'not a session'); return
    close = cal.session_close(day).tz_convert('America/New_York'); nxt = cal.next_session(day)
    cut = min(pd.Timestamp(f'{day:%Y-%m-%d} 15:45', tz='America/New_York'), close - pd.Timedelta(minutes=15))
    if at: assert dry, '--cut needs --dry'; cut = pd.Timestamp(f'{day:%Y-%m-%d} {at}', tz='America/New_York')
    if not cut <= now < close and not dry: print(day.date(), f'cut {cut:%H:%M}, close {close:%H:%M}: not this run ({now:%H:%M})'); return
    if now < cut + pd.Timedelta(seconds=10): time.sleep((cut + pd.Timedelta(seconds=10) - now).total_seconds())   # the last minute bar must be complete
    old = pd.read_parquet(OUT); ev = due(day, nxt, pd.Timestamp.now(tz='UTC')); have = set(zip(old.ticker, old.d)); n = len(ev)
    ev = ev[[x not in have for x in zip(ev.ticker, ev.d)]]; print(day.date(), 'due', n, 'new', len(ev), 'cut', f'{cut:%H:%M}', flush=True)
    if ev.empty: return
    bad = []
    def run(e):
        try: return live_one(e, day, nxt, cut.value)
        except Exception as x: bad.append(f'{e.ticker}: {type(x).__name__} {str(x)[:80]}'); return None
    with ThreadPoolExecutor(12) as ex: rows = [x for x in ex.map(run, ev.itertuples()) if x]
    r = pd.DataFrame(rows).reindex(columns=[c for c in old.columns])
    for leg in ('call', 'put', 'spot'):
        ts = pd.to_datetime(r[f'{leg}_bar_ts'], utc=True); r[f'stale_{leg}'] = (cut - ts > pd.Timedelta(minutes=15)).astype('boolean').mask(ts.isna())
    print('priced', int(r.implied_move_pct.notna().sum()), 'of', len(r), '| failed', len(bad), bad[:5], flush=True)
    if dry: print(r[['ticker', 'd', 'session', 'spot', 'expiry', 'strike', 'straddle', 'implied_move_pct', 'n_strikes_pair', 'stale_call', 'stale_put']].to_string()); return
    if len(r):
        os.makedirs(SH, exist_ok=True)
        while True:   # the stamp is inside the file, so it is set 2-3 s ahead and the replace lands before it: never earlier than the rows are readable
            t = pd.Timestamp.now(tz='UTC').ceil('s') + pd.Timedelta(seconds=2); r['available_at'] = t
            r = r.astype({c: old[c].dtype for c in old.columns}); d = pd.concat([old, r], ignore_index=True)
            assert d.iloc[:len(old)].equals(old.reset_index(drop=True)), 'a stored row would change'
            d.to_parquet(OUT + '.part', index=False)
            if pd.Timestamp.now(tz='UTC') < t: break
        sh = SH + f'live_{day:%Y-%m-%d}.parquet'; k = pd.concat([pd.read_parquet(sh), r], ignore_index=True) if os.path.exists(sh) else r
        k.to_parquet(sh + '.tmp', index=False); os.replace(sh + '.tmp', sh)
        os.replace(OUT + '.part', OUT); late = (pd.Timestamp.now(tz='UTC') - t).total_seconds()
        print('stored', len(r), 'rows, total', len(d), 'available_at', t, f'file replaced {late:+.1f} s from it', flush=True)
    if bad: sys.exit(1)


def main():
    a = sys.argv[1:]
    if a[:1] == ['live']: return live('--dry' in a, next((x.split('=')[1] for x in a if x.startswith('--cut=')), None))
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
        if os.path.exists(SH + f'live_{day:%Y-%m-%d}.parquet'): continue   # priced live that day: no second rows
        if os.path.exists(p): continue
        try: r = one(day, g, g.rd.iloc[0])
        except OSError as x: print('SKIP_UNREADABLE', day.date(), str(x)[:80], flush=True); continue
        r.to_parquet(p + '.tmp', index=False); os.replace(p + '.tmp', p)
        print(day.date(), len(g), int(r.get('implied_move_pct', pd.Series(dtype=float)).notna().sum()), flush=True)


main()
