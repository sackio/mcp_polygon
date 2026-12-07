"""Shared month-end snapshot fill for cik_ticker_monthend_pit_v1 and security_type_monthend_pit_v1 (navigator-8 617ed74f, quantum-navigator 90d96b03; plan:P20).

missing(snap m) = tickers with a stock_day_aggs_adj bar in m's month that are absent from snap m.
fill: a missing ticker whose nearest EARLIER snap row (strictly before m) is active, type CS, cik present
      is added to snap m with that row's cik/type/figi, stamped like snap m (available_at of snap m),
      available_basis 'filled_earlier_snap'. Never from a later snap (a later cik for a reused ticker is the future).
rest: missing tickers not filled are returned for the type lane to serve as type 'unknown' (available_basis 'bar_no_snap').
"""
import os, pandas as pd
R = os.environ.get('MP_ROOT') or os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
SNAP = R + '/data/refdata/ticker_snapshots_monthend.parquet'
BARS = R + '/data/refdata/stock_day_aggs_adj.parquet'


def load_snaps():
    d = pd.read_parquet(SNAP, columns=['snap', 'ticker', 'cik', 'type', 'composite_figi', 'active_flag', 'fetched_at', 'available_at'])
    d['snap'] = pd.to_datetime(d.snap)
    mod = (d.snap + pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    fetched = d.fetched_at.notna()
    d['available_at'] = mod.where(~fetched, pd.to_datetime(d.available_at, utc=True))
    d['available_basis'] = 'modelled_snap+1d'
    d.loc[fetched, 'available_basis'] = 'fetched'
    return d.drop(columns=['fetched_at'])


def fill(d):
    """d = load_snaps(). Returns (filled rows, unfilled missing (snap, ticker, available_at), report df)."""
    import pyarrow.dataset as pds
    b = pds.dataset(BARS).to_table(columns=['date', 'ticker']).to_pandas()
    b['m'] = pd.to_datetime(b.date).dt.to_period('M')
    bm = b[['m', 'ticker']].drop_duplicates()
    sn = d.groupby('snap').agg(snap_avail=('available_at', 'max')).reset_index()
    sn['m'] = sn.snap.dt.to_period('M')
    miss = bm.merge(sn, on='m').merge(d[['snap', 'ticker']].assign(_in=1), on=['snap', 'ticker'], how='left')
    miss = miss[miss._in.isna()].drop(columns=['_in', 'm'])
    prev = d[['snap', 'ticker', 'cik', 'type', 'composite_figi', 'active_flag']].rename(columns={'snap': 'from_snap'})
    miss = miss.sort_values('snap'); prev = prev.sort_values('from_snap')
    j = pd.merge_asof(miss, prev, left_on='snap', right_on='from_snap', by='ticker', direction='backward', allow_exact_matches=False)
    ok = j.from_snap.notna() & (j.active_flag == True) & (j.type == 'CS') & j.cik.notna() & (j.cik.astype(str).str.len() > 0)
    f = j[ok].copy()
    f['available_at'] = f.snap_avail
    f['available_basis'] = 'filled_earlier_snap'
    f['gap_months'] = (f.snap.dt.to_period('M') - f.from_snap.dt.to_period('M')).apply(lambda x: x.n)
    rest = j[~ok][['snap', 'ticker', 'snap_avail']].rename(columns={'snap_avail': 'available_at'})
    return f, rest
