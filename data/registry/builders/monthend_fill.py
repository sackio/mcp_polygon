"""Shared month-end snapshot fill for cik_ticker_monthend_pit_v1 and security_type_monthend_pit_v1 (navigator-8 617ed74f, quantum-navigator 90d96b03; plan:P20).

missing(snap m) = tickers with a stock_day_aggs_adj bar in m's month that are absent from snap m.
fill: a missing ticker whose nearest EARLIER snap row (strictly before m) is active, type CS, cik present
      is added to snap m with that row's cik/type/figi, stamped like snap m (available_at of snap m),
      available_basis 'filled_earlier_snap'. Never from a later snap (a later cik for a reused ticker is the future).
cik_basis: vendor | unique | dominant (recovered, builders/cik_recover.py) | null; filled rows carry the source row's basis.
rest: missing tickers not filled are returned for the type lane to serve as type 'unknown' (available_basis 'bar_no_snap').
"""
import os, pandas as pd
R = os.environ.get('MP_ROOT') or os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
SNAP = R + '/data/refdata/ticker_snapshots_monthend.parquet'
SUPP = R + '/data/refdata/ticker_snapshots_monthend_supp.parquet'   # vendor-hole rows from a prior-day listing (see load_snaps)
BARS = R + '/data/refdata/stock_day_aggs_adj.parquet'
EDGAR = os.environ.get('SEC_FIRST_FILING') or '/mnt/overflow/massive/sec_first_filing/sec_first_filing.parquet'   # builders/sec_first_filing.py


def load_snaps():
    d = pd.read_parquet(SNAP, columns=['snap', 'ticker', 'name', 'cik', 'type', 'composite_figi', 'active_flag', 'delisted_utc', 'fetched_at', 'available_at'])
    # Vendor-hole supplement (quantum-data 12-10 c58214ff): the vendor's listing for snap 2010-03-31 omits 303 tickers (MSFT, NVDA, ...) that its
    # listing for 2010-03-30 carries (re-pulled 12-10: same 15,020 rows). SUPP holds those rows from the PRIOR-DAY listing, added to that snap only
    # for tickers absent from it, stamped like the snap (modelled snap+1d; a record of an earlier date is no look-ahead), available_basis 'prior_day_listing'.
    s = pd.read_parquet(SUPP)
    s = s[~s.set_index(['snap', 'ticker']).index.isin(d.assign(snap=d.snap.astype(str)).set_index(['snap', 'ticker']).index)]
    s = s.assign(fetched_at=pd.NaT, available_at=pd.NaT, _supp=True)[d.columns.tolist() + ['_supp']]
    d = pd.concat([d.assign(_supp=False), s], ignore_index=True)
    d['snap'] = pd.to_datetime(d.snap)
    mod = (d.snap + pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    fetched = d.fetched_at.notna()
    d['available_at'] = mod.where(~fetched, pd.to_datetime(d.available_at, utc=True))
    d['available_basis'] = 'modelled_snap+1d'
    d.loc[fetched, 'available_basis'] = 'fetched'
    d.loc[d._supp, 'available_basis'] = 'prior_day_listing'
    d = d.drop(columns='_supp')
    # CIK gate (quantum-navigator 12-07, every basis): a vendor cik is kept only if that CIK is OPERATING by the snap, i.e. its first periodic report
    # or first exchange registration (cik_recover.operating_from) is on or before the snap. This nulls the vendor's back-dated current cik (DIS 2003
    # shows 0001744489), registration-only holdcos (1744489 2018-06..2019-02) and non-issuer CIKs (13F filers/advisers: AAC -> Renaissance Technologies).
    from cik_recover import operating_from
    f = pd.read_parquet(EDGAR, columns=['cik', 'first_periodic_date', 'first_listing_date'])
    opd = dict(zip(f.cik, operating_from(f)))
    hascik = d.cik.notna() & (d.cik.astype(str).str.len() > 0)
    op = pd.to_numeric(d.cik, errors='coerce').map(opd)
    bad = hascik & (op.isna() | (d.snap < op))
    d['cik_gated'] = bad
    # recovery (navigator-8 12-07): the CIK that held the ticker at the snap, by EDGAR name; builders/cik_recover.py (fails the build on a PIT violation)
    from cik_recover import recover
    rec = recover(d.loc[bad, ['snap', 'name', 'cik']])
    d['cik_basis'] = None
    d.loc[d.cik.notna() & (d.cik.astype(str).str.len() > 0) & ~bad, 'cik_basis'] = 'vendor'
    d.loc[bad, 'cik'] = rec.rec_cik.values
    d.loc[bad, 'cik_basis'] = [h if c is not None else None for h, c in zip(rec.rec_how, rec.rec_cik)]
    print('cik gate: nulled', int(bad.sum()), 'rows', d.loc[bad, 'ticker'].nunique(), 'tickers; recovered', int(rec.rec_cik.notna().sum()), rec.rec_how.value_counts().to_dict(), flush=True)
    return d.drop(columns=['fetched_at', 'name'])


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
    prev = d[['snap', 'ticker', 'cik', 'cik_basis', 'type', 'composite_figi', 'active_flag']].rename(columns={'snap': 'from_snap'})
    miss = miss.sort_values('snap'); prev = prev.sort_values('from_snap')
    j = pd.merge_asof(miss, prev, left_on='snap', right_on='from_snap', by='ticker', direction='backward', allow_exact_matches=False)
    ok = j.from_snap.notna() & (j.active_flag == True) & (j.type == 'CS') & j.cik.notna() & (j.cik.astype(str).str.len() > 0)
    f = j[ok].copy()
    f['available_at'] = f.snap_avail
    f['available_basis'] = 'filled_earlier_snap'
    f['gap_months'] = (f.snap.dt.to_period('M') - f.from_snap.dt.to_period('M')).apply(lambda x: x.n)
    rest = j[~ok][['snap', 'ticker', 'snap_avail']].rename(columns={'snap_avail': 'available_at'})
    return f, rest
