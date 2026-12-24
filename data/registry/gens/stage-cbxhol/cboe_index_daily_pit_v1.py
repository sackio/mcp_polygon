#!/usr/bin/env python3
"""cboe_index_daily_pit_v1: daily values of the Cboe indices (SPX, VIX, VIX9D, VIX3M, VIX6M, VVIX) with when each value was known. plan:P20
Why: the Massive plan refuses I:SPX and I:VIX, and the *_daily_cboe stores answer nothing before our first capture (2026-11-14), so a replay of an
earlier day could not read them (quantum-navigator 56ebead4, quantum-reviewer 7fc8da71).
Rows: symbol, date, open, high, low, close (SPX and VVIX: close only), available_at (UTC), available_basis, xnys_session. One row per value we saw:
  backfill   dates already in the first capture: MODELLED, date 21:45 ET, the release vix_daily_cboe is registered with (Cboe posts the close
             17:40-21:40 ET); a date the exchange was closed = 08:00 ET on the next session. The value is the one in that capture: a revision made before 2026-11-14 cannot be seen.
  modelled_backcast  backfill dates before Cboe first published that index (LIVE below): same stamp and value, but nobody could read them that day.
  captured   later dates, and later values of a date (Cboe revised VIX of 2026-11-27..12-02 on 12-07): when we first held them.
SPX rows on a day the exchange was closed are left out (1985-09-27; 2026-12-06, a Sunday that repeats Friday). VIX is published on some exchange holidays:
those rows stay, xnys_session = false. SPX 1999-12-31 is missing at the source.
APPEND-ONLY: stored rows never change. The first run (--seed) replays our captures; later runs compare the live files with the newest stored value.
Usage: cboe_index_daily_pit_v1.py [--seed] ; dirs: CBX_IN, CBX_OUT, CBX_SNAP"""
import bisect, os, sys, time, pandas as pd, exchange_calendars as xc
H = os.path.dirname(os.path.abspath(__file__)); RD = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
IN = os.environ.get('CBX_IN') or RD; OUT = os.path.join(os.environ.get('CBX_OUT') or RD, 'cboe_index_daily_pit_v1.parquet')
SNAP = os.environ.get('CBX_SNAP') or RD + '/_snapshots'; ET = 'America/New_York'
F = {'SPX': 'spx_daily_cboe', 'VIX': 'vix_daily_cboe', 'VIX9D': 'vix9d_daily_cboe', 'VIX3M': 'vix3m_daily_cboe', 'VIX6M': 'vix6m_daily_cboe', 'VVIX': 'vvix_daily_cboe'}
LIVE = {'VIX': '2003-09-22', 'VVIX': '2012-03-14', 'VIX9D': '2013-10-01', 'VIX6M': '2013-11-27'}   # first publication of the index in this form (quantum-reviewer b711780)
V = ['open', 'high', 'low', 'close']; COLS = ['symbol', 'date'] + V + ['available_at', 'available_basis', 'xnys_session']
_c = xc.get_calendar('XNYS', start='1975-01-02', end=(pd.Timestamp.now() + pd.Timedelta(days=300)).normalize()); SESS = set(_c.sessions.strftime('%Y-%m-%d')) | {'1999-12-31'}


def read(sym, path):
    d = pd.read_parquet(path).rename(columns={'spx': 'close', 'vvix': 'close'}); d['date'] = d.date.astype(str).str[:10]
    for c in V:
        d[c] = d[c].astype(float) if c in d else float('nan')
    d = d[d.close.notna()].drop_duplicates('date'); d.insert(0, 'symbol', sym)
    return d[d.date.isin(SESS)] if sym == 'SPX' else d


def release(dates):
    """Modelled release: 21:45 ET on the date; a date the exchange was closed, 08:00 ET on the next XNYS session (the 2026-11-26 close was
    not in our 17:40 ET capture that day and was first held 11-27 07:43 ET; quantum-reviewer 3836eb1)."""
    S = sorted(SESS); t = [f'{d} 21:45' if d in SESS else f'{S[bisect.bisect_right(S, d)]} 08:00' for d in dates]
    return pd.DatetimeIndex(pd.to_datetime(t)).tz_localize(ET).tz_convert('UTC')


def fresh(new, last):
    """Rows of `new` whose (date, values) differ from the newest value held (last: date -> tuple)."""
    return new[[last.get(r[0]) != r[1:] for r in key(new)]]


key = lambda d: [(t,) + tuple(None if x != x else round(x, 6) for x in v) for t, *v in d[['date'] + V].itertuples(index=False)]


def main():
    have = pd.read_parquet(OUT) if os.path.exists(OUT) else None
    if (have is None) != ('--seed' in sys.argv):
        sys.exit('REFUSED: ' + ('no stored table; seed it with --seed' if have is None else 'the table exists; --seed would rewrite it'))
    add = []
    for sym, f in F.items():
        if have is None:
            last, D = {}, f'{SNAP}/{f}/'
            t = pd.read_csv(D + '_captures.tsv', sep='\t'); t['capture_at'] = pd.to_datetime(t.capture_at, utc=True, format='ISO8601')
            for i, r in enumerate(t.sort_values('capture_at').itertuples()):
                n = fresh(read(sym, D + r.file), last); last.update({k[0]: k[1:] for k in key(n)})
                rel = release(n.date)
                past = i == 0; basis = ['modelled_backcast' if t < LIVE.get(sym, '') else 'modelled_release' for t in n.date] if past else 'captured'
                add.append(n.assign(available_at=rel if past else r.capture_at, available_basis=basis))
        else:
            h = have[have.symbol == sym].sort_values('available_at').drop_duplicates('date', keep='last')
            n = fresh(read(sym, f'{IN}/{f}.parquet'), {k[0]: k[1:] for k in key(h)})
            gone = set(h.date) - set(read(sym, f'{IN}/{f}.parquet').date)
            if gone: print(f'WARN {sym}: {len(gone)} stored dates no longer in the source, kept: {sorted(gone)[-3:]}')
            add.append(n.assign(available_at=pd.NaT, available_basis='captured'))
    n = pd.concat([a for a in add if len(a)], ignore_index=True) if any(len(a) for a in add) else pd.DataFrame(columns=COLS)
    if not len(n):
        open(OUT + '.checked', 'a').close(); os.utime(OUT + '.checked'); print('cboe_index_daily_pit_v1: nothing new,', len(have), 'rows'); return
    n['xnys_session'] = n.date.isin(SESS)
    stamp = None
    if have is not None:
        stamp = pd.Timestamp.now(tz='UTC').ceil('s') + pd.Timedelta(seconds=5); n['available_at'] = stamp   # the file is in place before this
    n['available_at'] = pd.to_datetime(n.available_at, utc=True).astype('datetime64[us, UTC]')
    o = pd.concat([have, n[COLS]], ignore_index=True) if have is not None else n[COLS].sort_values(['symbol', 'date', 'available_at']).reset_index(drop=True)
    assert not o.duplicated(['symbol', 'date', 'available_at']).any()
    assert have is None or o.iloc[:len(have)].reset_index(drop=True).equals(have.reset_index(drop=True)), 'a stored row changed'
    o.to_parquet(OUT + '.part', index=False)
    if stamp is not None and pd.Timestamp.now(tz='UTC') >= stamp: os.remove(OUT + '.part'); sys.exit('REFUSED: the write took longer than the stamp allows; rerun')
    os.replace(OUT + '.part', OUT)
    print('cboe_index_daily_pit_v1:', len(o), 'rows,', len(n), 'new:', n.groupby('symbol').date.agg(['size', 'max']).to_dict('index') if len(n) else '')


main()
