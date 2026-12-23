"""Last step of cik_ticker_monthend_pit.py (quantum-data 20ddd10c, navigator-2 353768e1 / fa387d89 / 6b701f00; plan:P20).
apply_holders: the reviewed (ticker, cik) decisions of cik_ticker_holder_reviewed_v1. move/blank rewrite cik inside their window; fill sets a cik on
  active rows without one; add inserts the reviewed missing rows. cik_vendor keeps what the row held before; cik_basis 'reviewed_holder'.
add_vendor_type: vendor_type = the type the vendor's own snapshot row of that month states (null = left blank), vendor_fund_name = its name reads
  as an exchange-traded fund. vendor_type_raw keeps the blank where vendor_type was filled: a blank block of active months is filled from the
  next month-end's type (same ticker and cik, <= 35 days), only for snaps up to TYPE_FILL_UNTIL, so a published row never changes later."""
import pandas as pd
FUND_NAME = (r'\bETFS?\b|\bETNS?\b|ISHARES|\bSPDR\b|PROSHARES|POWERSHARES|EXCHANGE[- ]TRADED|\bETRACS\b|INDEX FUND|\bINDEX SHARES\b|DIREXION SHARES|VANGUARD .*INDEX')
TYPE_FILL_UNTIL = '2026-11-30'


def apply_holders(d, t):
    d = d.reset_index(drop=True).copy(); s = d.snap.astype(str).str[:10]; d['cik_vendor'] = d.cik
    cur = pd.to_numeric(d.cik, errors='coerce'); on = d.active.fillna(False).astype(bool); hit = pd.Series(False, index=d.index)
    by = d.groupby('ticker').indices; n = {}
    for r in t[t.action.isin(['move', 'blank'])].itertuples():
        i = by.get(r.ticker)
        if i is None: continue
        i = i[((cur.values[i] == int(r.cik)) & (s.values[i] >= r.snap_from) & (s.values[i] <= r.snap_to) & ~hit.values[i])]
        d.loc[i, 'cik'] = r.cik_new; hit.iloc[i] = True; n[r.action] = n.get(r.action, 0) + len(i)
    for r in t[t.action.eq('fill')].itertuples():
        i = by.get(r.ticker)
        if i is None: continue
        i = i[(cur.isna().values[i] & on.values[i] & (s.values[i] >= r.snap_from) & (s.values[i] <= r.snap_to) & ~hit.values[i])]
        d.loc[i, 'cik'] = r.cik_new; hit.iloc[i] = True; n['fill'] = n.get('fill', 0) + len(i)
    d.loc[hit, 'cik_basis'] = 'reviewed_holder'
    have = set(zip(d.ticker, s)); add = []
    for r in t[t.action.eq('add')].itertuples():
        if (r.ticker, r.snap_from) in have or not (s == r.snap_from).any(): continue
        x = d[s == r.snap_from].iloc[[0]].copy()
        x['ticker'] = r.ticker; x['cik'] = r.cik_new; x['cik_vendor'] = None; x['composite_figi'] = None; x['active'] = True; x['delisted_utc'] = pd.NaT
        x['cik_basis'] = 'reviewed_holder'; add.append(x)
    n['add'] = len(add); print('reviewed holders applied', n, flush=True)
    return pd.concat([d] + add, ignore_index=True)


# Reviewed holders that had filed with the SEC by the snap but not yet a periodic report or listing (quantum-reviewer d22ae30: not look-ahead)
FILED_NOT_OPERATING = {'XNL', 'FBSI', 'FRE', 'KENT', 'STRN', 'BRRWW', 'PSPT', 'SNI', 'SNIw', 'VPGw', 'CBYL', 'JAX', 'WINS'}


def gate_reviewed(d, f):
    """apply_holders runs after the CIK gate, so the gate is applied again to its rows. f: sec_first_filing (cik, first_filing_date) + operating (operating_from).
    A reviewed cik must be operating by the snap; a ticker in FILED_NOT_OPERATING needs any filing by the snap. The build stops otherwise."""
    r = d[d.cik_basis.eq('reviewed_holder') & d.cik.notna()]; k = lambda s: pd.to_numeric(s, errors='coerce')
    g = f.assign(k=k(f.cik)).drop_duplicates('k').set_index('k'); snap = pd.to_datetime(r.snap)
    op = k(r.cik).map(g.operating); ff = k(r.cik).map(pd.to_datetime(g.first_filing_date)); ex = r.ticker.isin(FILED_NOT_OPERATING)
    bad = r[~((op <= snap) | (ex & (ff <= snap)))]
    print('reviewed holder gate: rows', len(r), 'exempt rows used', int((ex & ~(op <= snap)).sum()), 'failing', len(bad), flush=True)
    assert not len(bad), 'reviewed cik not operating by its snap:\n' + bad.groupby(['ticker', 'cik']).snap.agg(['min', 'max', 'size']).head(20).to_string()


def add_vendor_type(d, snaps):
    """snaps: the vendor snapshot rows (snap, ticker, type, name) of every month, vendor-hole supplement included."""
    sn = snaps.assign(k=snaps.snap.astype(str).str[:10]).drop_duplicates(['k', 'ticker'], keep='last')
    sn['vendor_type_raw'] = sn.type.where(sn.type.notna() & (sn.type.astype(str).str.strip() != ''), None)
    u = pd.Series(sn.name.unique()); f = dict(zip(u, u.fillna('').astype(str).str.upper().str.contains(FUND_NAME, regex=True)))
    sn['vendor_fund_name'] = sn.name.map(f).fillna(False).astype(bool)
    d = d.assign(k=d.snap.astype(str).str[:10]).merge(sn[['k', 'ticker', 'vendor_type_raw', 'vendor_fund_name']], on=['k', 'ticker'], how='left')
    d['vendor_fund_name'] = d.vendor_fund_name.fillna(False).astype(bool)
    d = d.sort_values(['ticker', 'k']).reset_index(drop=True); act = d.active.fillna(False).astype(bool)
    c = d.cik.where(d.cik.notna(), '~')
    run = ((~act) | (c != c.shift()) | (d.ticker != d.ticker.shift())).cumsum()   # a missing cik equals a missing cik: most funds have none
    blank = d.vendor_type_raw.isna() & act; blk = (blank != blank.shift()).cumsum(); same = run.shift(-1) == run
    days = (pd.to_datetime(d.k.shift(-1)) - pd.to_datetime(d.k)).dt.days
    end = blank & same & d.vendor_type_raw.shift(-1).notna() & (days <= 35)
    nxt = d.vendor_type_raw.shift(-1).where(end).groupby(blk).transform('last')
    # the block's rows of an earlier run (a cik change inside the block) take nothing
    ok = blank & nxt.notna() & (run == run.where(end).groupby(blk).transform('last')) & (d.k <= TYPE_FILL_UNTIL)
    d['vendor_type'] = d.vendor_type_raw.where(~ok, nxt)
    print('vendor_type filled', int(ok.sum()), 'months; left blank on active rows', int((d.vendor_type.isna() & act).sum()), flush=True)
    return d.drop(columns='k')
