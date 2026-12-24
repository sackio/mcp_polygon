#!/usr/bin/env python3
"""cs_universe_v1 + ticker_sector_pit_v1: the cross-section universe and the ticker -> sector map as DATA (quantum-navigator ASSIGN
12-10 a6517b1a item 3 + ruling 17651631: point-in-time SIC for stocks, ETF stated sector from inception, labels = SIC divisions; the
25-name list is a NAMED universe, not library code; memo 8adf009b; plan:P20). Replaces qf-library alpha/sectors.rs DEFAULT_CS_UNIVERSE
+ sector_for_ticker_static (a static map is lookahead: its META is "communication" at every date).

Provenance kind derived_asof (navigator 12-10 05:17Z), the same contract as refdata-scripts/security_events_pit.py:
  INPUTS ARE VERSIONS STORES ONLY (cik_ticker_monthend_pit_v1, sic_by_cik_pit_v1); every output row carries
  inputs_visible_at = max(visible_at of the input rows it was computed from) and available_at = max(their available_at); every condition
  on other rows looks only at input rows that precede it, so rebuilding from the inputs as visible at t (--cut t) gives exactly the
  stored rows visible at t, under both notions (visible_at, available_at). Planted 2099 rows are dropped.

cs_universe_v1 (latest_per [universe, figi]): universe, figi, ticker, member, available_at, inputs_visible_at.
  A member is an INSTRUMENT (composite FIGI, constants below; resolved once from today's tickers and FROZEN here, never re-resolved at
  build time). Tickers are reused (META 2021-06..2022-01 = an ETF, HYG 2004-02..2007-03 = a CORTS trust, FB from 2025-06 = a ProShares
  ETF) and renamed (FB -> META 2022-06, IGW -> SOXX 2010-10). A version at each month-end snap where the FIGI's ticker changes, it first
  appears (member True) or is absent from a snap after appearing (member False; stamped with the newest stamp of that snap's rows).
  cs_default_25 is stamped no earlier than 2026-05-06 00:00 ET, the day the list entered qf_library (LIST_FLOOR).
  Rows the vendor left without a FIGI are not matched (GLD before 2008-05: GLD enters 2008-06, late, never early).
ticker_sector_pit_v1 (latest_per [ticker]): ticker, cik, sic, sic_major_group, sic_division, etf_stated_sector, sector_source,
  available_at, inputs_visible_at, grp_sector, grp_industry (the alias group columns; same-row derivation, see grp()).
  stocks: the CIK the ticker maps to (cik_ticker_monthend_pit_v1, a version where it changes) x that CIK's SIC (sic_by_cik_pit_v1;
          several SIC rows of one cik at one instant: the higher store seq wins); a version at every change of either. A CIK change
          to a CIK with no SIC in force (or to no CIK) writes a null-sector row that ENDS the previous label.
  ETFs:   ETF_SECTOR (the fund's stated sector), keyed by FIGI, from the first snap the FIGI is seen under each ticker; from then that
          ticker's SIC rows are not emitted (sector_source etf_stated). ETFs outside ETF_SECTOR carry no row.
  etf_stated_factor (12-22, quantum-data 3d480078): the one factor an ETF's NAME states (FACTOR regexes; none/several/levinv -> null),
          names = ticker_snapshots_monthend type ETF, a version per ticker where it changes; available_at = snap+1d 00:00 ET
          (available_basis modelled_snap+1d) or max(that, fetched_at) (fetched), inputs_visible_at = the file's own stamp; sector
          rows carry available_basis 'store'. A factor-only row copies the newest sector row before it.
  etf_stated_size (12-22, quantum-data 39ed654a): small | mid | large | micro, the one size an ETF's NAME states by the registry entry's
          params etf_size_<size> (cap words + size-ruled index families); none/two sizes/levinv -> null; same rows/stamps as the factor.
  available_basis (12-23, quantum-reviewer 989d7089): the sector rows are derived twice, with and without the backfill_next_snap rows of
          cik_ticker_monthend_pit_v1. A row the second derivation also holds is 'store'; a row that exists only because of a
          backfilled ticker -> cik row (its start, or a SIC change before an ordinary row confirms the cik) is
          'store_backfill_next_snap'. Dropping those rows gives exactly the table built without backfilled mapping rows.
APPEND-ONLY: the existing file must be an exact subset of the new derivation, else REFUSED; --restate rewrites ticker_sector_pit_v1
whole (RESTATED 2026-12-22, active-only cik states, quantum-data cdaba46b).
Usage: cs_universe_sector_v1.py [--asof DIR] [--cut ISO_T [--notion visible_at|available_at]] --out-dir DIR"""
import argparse, os, shutil, sys, pandas as pd
import pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from levinv_class import hit
ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof'); ap.add_argument('--cut')
ap.add_argument('--restate', action='store_true', help='rewrite ticker_sector_pit_v1 whole (a signed RESTATED stage), skipping append-only')
ap.add_argument('--only-universe', action='store_true', help='write cs_universe_v1 only')
ap.add_argument('--notion', default='visible_at', choices=['visible_at', 'available_at'])
ap.add_argument('--out-dir', default=os.environ.get('CS_OUT_DIR'), required=not os.environ.get('CS_OUT_DIR')); a = ap.parse_args()
BACKFILL = 'backfill_next_snap'   # cik_ticker_monthend_pit_v1.available_basis of a snap filled from the next one (stage-ck)
SENTINEL = 4_000_000_000_000_000_000
FIGI = {'SPY': 'BBG000BDTBL9', 'QQQ': 'BBG000BSWKH7', 'IWM': 'BBG000CGC9C4', 'DIA': 'BBG000BTDS98', 'XLK': 'BBG000BJ7007',
        'XLF': 'BBG000BJ29X7', 'XLE': 'BBG000BJ20S2', 'XLY': 'BBG000BJ1MF9', 'XLV': 'BBG000BHVSG6', 'XLP': 'BBG000BJ10N8',
        'XLI': 'BBG000BJ2RF7', 'XLB': 'BBG000BHNNF7', 'XLU': 'BBG000BJ7G75', 'XLRE': 'BBG00B597128', 'XLC': 'BBG00L5F9F38',
        'AAPL': 'BBG000B9XRY4', 'MSFT': 'BBG000BPH459', 'NVDA': 'BBG000BBJQV0', 'TSLA': 'BBG000N9MNX3', 'AMZN': 'BBG000BVPV84',
        'META': 'BBG000MM2P62', 'GLD': 'BBG000CRF6Q8', 'SOXX': 'BBG000JP3063', 'TLT': 'BBG000BJKYW3', 'HYG': 'BBG000R2T3H9'}
SECTOR_ETFS = ['XLK', 'XLF', 'XLE', 'XLY', 'XLV', 'XLP', 'XLI', 'XLB', 'XLU', 'XLRE', 'XLC']   # the 11 Select Sector SPDRs
UNIVERSES = {'cs_default_25': list(FIGI.values()),   # qf-library DEFAULT_CS_UNIVERSE, by instrument
             'sector_etfs': [FIGI[t] for t in SECTOR_ETFS]}   # navigator 21d82d49: universe:grp:sector_etfs
# when a universe's member LIST came to exist: no row of it is available earlier (quantum-data 12-23, audit N17: cs_default_25
# entered qf_library 2026-05-06, quantum-feed c79431253; the same 25 tickers were the QFI_CS_TICKERS default from 2026-02-25 15:30 ET,
# a561696b5, so the floor is late, never early). sector_etfs has no floor: membership is every Select Sector SPDR, from each fund's start.
LIST_FLOOR = {'cs_default_25': '2026-05-06 00:00'}   # ET
ETF_SECTOR = {'SPY': 'broad market (S&P 500)', 'QQQ': 'broad market (Nasdaq-100)', 'IWM': 'broad market (Russell 2000)',
              'DIA': 'broad market (Dow Jones Industrial Average)', 'XLK': 'technology', 'XLF': 'financials', 'XLE': 'energy',
              'XLY': 'consumer discretionary', 'XLV': 'health care', 'XLP': 'consumer staples', 'XLI': 'industrials', 'XLB': 'materials',
              'XLU': 'utilities', 'XLRE': 'real estate', 'XLC': 'communication services', 'SOXX': 'semiconductors', 'GLD': 'gold',
              'TLT': 'US Treasury bonds 20+ years', 'HYG': 'US high-yield corporate bonds'}
DIV = [(100, 999, 'Agriculture, Forestry, And Fishing'), (1000, 1499, 'Mining'), (1500, 1799, 'Construction'),
       (2000, 3999, 'Manufacturing'), (4000, 4999, 'Transportation, Communications, Electric, Gas, And Sanitary Services'),
       (5000, 5199, 'Wholesale Trade'), (5200, 5999, 'Retail Trade'), (6000, 6799, 'Finance, Insurance, And Real Estate'),
       (7000, 8999, 'Services'), (9100, 9729, 'Public Administration'), (9900, 9999, 'Nonclassifiable Establishments')]
UCOLS = ['universe', 'figi', 'ticker', 'member', 'available_at', 'inputs_visible_at']
SCOLS = ['ticker', 'cik', 'sic', 'sic_major_group', 'sic_division', 'etf_stated_sector', 'sector_source', 'available_at', 'inputs_visible_at']
FACTOR = [('momentum', r'\bmomentum\b'), ('value', r'\bvalue\b'), ('growth', r'\bgrowth\b'), ('quality', r'\bquality\b'),
          ('low volatility', r'\b(low|min(imum)?)\s+vol(atility)?\b'), ('size', r'\bsize\b'), ('high beta', r'\bhigh\s+beta\b')]


def etf_factor(name):
    """The factor an ETF's name states (quantum-data 3d480078, Ben via navigator: a rule over the name, never a ticker list): exactly one
    of FACTOR's patterns matches, case-insensitive, word-bounded. None when no factor or more than one is stated ('Momentum & Value',
    'Quality Growth'), and None for leveraged / inverse funds by the levinv name rule (levinv_class.hit, the rule levinv_map_pit_v1 uses)."""
    import re
    if not isinstance(name, str) or not name or hit(name): return None   # a null name is None on the host, NaN in the k8s image
    f = [k for k, rx in FACTOR if re.search(rx, name, re.I)]
    return f[0] if len(f) == 1 else None
def size_rules():
    """etf_stated_size rules, read from the registry entry's signed params (no constant here; quantum-data 39ed654a): params
    etf_size_<size> = one regex over the fund name, cap words plus the index families whose membership rule is size. Registry file:
    QF_REGISTRY_V0 (a staging gen) else the live registry_v0.json."""
    import json
    f = os.environ.get('QF_REGISTRY_V0') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'registry_v0.json')
    e = next(d for d in json.load(open(f))['datasets'] if d['name'] == 'ticker_sector_pit_v1')
    r = sorted((k[len('etf_size_'):], v) for k, v in (e.get('params') or {}).items() if k.startswith('etf_size_'))
    assert r, f'no etf_size_* params in ticker_sector_pit_v1 of {f}'
    return r


def etf_size(name, rules):
    """The size an ETF's name states: exactly one size's rule matches (several rules of ONE size are one answer: 'S&P 500 Large Cap').
    None when none or two sizes ('Small/Mid Cap'), and None for leveraged / inverse funds (levinv_class.hit)."""
    import re
    if not isinstance(name, str) or not name or hit(name): return None   # a null name is None on the host, NaN in the k8s image
    z = {k for k, rx in rules if re.search(rx, name, re.I)}
    return z.pop() if len(z) == 1 else None


GRP = ['grp_sector', 'grp_industry']   # derived from the same row only (no new stamps): see grp() below


def grp(df):
    """One group column per alias (navigator 12-15 05:26Z: qe reads exactly the alias col, never a fallback). grp_sector =
    sic_division, else 'etf:' + etf_stated_sector; grp_industry = sic_major_group, else the same ETF value. The prefix keeps the
    funds' stated sectors out of the SIC taxonomy. A null-sector row (a label ENDED) stays null = in no group."""
    df = df.copy(); e = ('etf:' + df.etf_stated_sector.astype('object')).where(df.etf_stated_sector.notna(), None)
    df['grp_sector'] = df.sic_division.astype('object').where(df.sic_division.notna(), e)
    df['grp_industry'] = df.sic_major_group.astype('object').where(df.sic_major_group.notna(), e)
    return df


def division(s):
    try: x = int(s)
    except (TypeError, ValueError): return None
    return next((n for lo, hi, n in DIV if lo <= x <= hi), None)



END = '~delisted'   # cik state of a ticker whose active run ended (quantum-data cdaba46b, 12-22)
FUND = '~fund'      # cik state of a month the vendor types the ticker a fund (navigator-2 fa387d89): ETF/ETN/ETS/ETV/INDEX, or blank type with a fund name
FUND_TYPES = ('ETF', 'ETN', 'ETS', 'ETV', 'INDEX')


def need(var):
    """A rule input: missing means REFUSED, never the rule silently off (without the traded months 1,000+ traded gaps end a label)."""
    f = os.environ.get(var)
    if not f or not os.path.isfile(f): sys.exit(f'REFUSED ticker_sector_pit_v1: {var} not set or not a file ({f})')
    return f


def stock_states(ct, filled=frozenset()):
    """A version per ticker where its state changes, from ACTIVE cik_ticker_monthend_pit_v1 rows only (quantum-data cdaba46b, 12-22,
    the fault the renames' cik route had: GPRO kept Gen-Probe's cik 820237 / SIC 3841 on inactive rows from the 2012-08-02 delisting
    until GoPro's first active snap). State = the cik of an active row (null cik is a state too: a ticker taken by a fund with no CIK),
    or END from the first inactive row after an active run, stamped by that row: available_at = max(its available_at, the previous
    state's), visible_at = its visible_at. Not its delisted_utc: a derived_asof row is available no earlier than its inputs (the --cut
    contract above), and the inactive row is what reports the delisting (GPRO: ends 2012-09-01, delisted_utc 2012-08-02). END writes a null-sector row (sector_source delisted), so no label
    carries into a gap or a reuse. Inactive rows before any active row write nothing (a leading null row ends nothing)."""
    # filled = the (ticker, snap) months ct was stripped of because the vendor row was backfilled (the without-backfill derivation): a known
    # gap in the vendor's snapshots, not an absence, so it adds no inactive row (FORTY 2016-07, SENEB 2013-04 read delisted otherwise).
    c = ct.sort_values(['ticker', 'snap']).copy()
    # A ticker ABSENT from a month-end snapshot is inactive that month (navigator-2 e334ebe1: ETH kept Ethan Allen's cik 896156
    # into 2023, its last ETH snap being 2021-08-31). For each row whose ticker skips the next global snap, add inactive rows for
    # the next two global snaps it misses (enough for the two-month END rule below), stamped by that snapshot's own times.
    g = c[c.snap <= pd.Timestamp.now().date()].groupby('snap').agg(ga=('available_at', 'min'), gv=('visible_at', 'min')).sort_index()
    gs = list(g.index); gi = {d: i for i, d in enumerate(gs)}
    nxt = c.groupby('ticker').snap.shift(-1)
    # CARRY (navigator-2 e9c15580, 12-23): an absent month in which the ticker traded on >= 5 days carries the previous ACTIVE
    # state (VIP: no snapshot row 2010-04..2026-06, traded through 2017-03). Only while such months follow each other without a
    # break; the first absent month under 5 days counts as inactive (then the END rule); a reappearance with any cik ends it.
    # A carried month is stamped no earlier than its snapshot and its last trading day (known at month-end, not look-ahead).
    t = pd.read_parquet(need('QFC_TRADED_MONTHS')); t = t[t.nd >= 5]
    la = pd.to_datetime(t.last_avail, utc=True).astype('datetime64[ns, UTC]').astype('int64')   # ns, as load() gives available_at
    tm = dict(zip(zip(t.ticker, t.m), la))
    vt = c.vendor_type if 'vendor_type' in c else pd.Series([None] * len(c), index=c.index)
    vf = c.vendor_fund_name if 'vendor_fund_name' in c else pd.Series([None] * len(c), index=c.index)
    add, carried = [], 0
    for tk, sn, nx, ck, ac, t_, f_ in zip(c.ticker, c.snap, nxt, c.cik, c.active, vt, vf):
        i = gi.get(sn)
        if i is None: continue
        j, off, carry = i + 1, 0, bool(ac)
        while j < len(gs) and not (nx == nx and nx is not None and gs[j] >= nx) and off < 2:
            if (tk, gs[j]) in filled: j += 1; continue
            hit = tm.get((tk, gs[j].strftime('%Y-%m'))) if carry else None
            if hit is not None:
                add.append((tk, gs[j], ck, max(g.ga.iloc[j], hit), g.gv.iloc[j], True, t_, f_)); carried += 1
            else:
                carry = False; off += 1
                add.append((tk, gs[j], ck, g.ga.iloc[j], g.gv.iloc[j], False, None, None))
            j += 1
    if add:
        ad = pd.DataFrame(add, columns=['ticker', 'snap', 'cik', 'available_at', 'visible_at', 'active', 'vendor_type', 'vendor_fund_name'])
        ad = ad[[x for x in ad.columns if x in c.columns]]
        c = pd.concat([c, ad], ignore_index=True).sort_values(['ticker', 'snap']).reset_index(drop=True)
        print(f'stock_states: {len(ad) - carried:,} absent-month inactive rows added, {carried:,} traded absent months carried', flush=True)
    act = c.active.fillna(False).astype(bool)
    c['state'] = c.cik.where(c.cik.notna(), '~').where(act, END)
    if 'vendor_type' in c:   # that month's snapshot type (step 2): a fund month ends the stock label; FUND (closed-end) keeps it
        fund = c.vendor_type.isin(FUND_TYPES) | (c.vendor_type.isna() & c.vendor_fund_name.fillna(False).astype(bool))
        # reviewed operating companies the vendor typed as funds, keyed ticker + cik (navigator-2 5b352f1c, cc5f843c): those months keep their SIC label
        ex = need('QFC_FUND_EXCEPTIONS'); e = pd.read_parquet(ex) if ex.endswith('.parquet') else pd.read_csv(ex)
        keys = set(zip(e.ticker.astype(str).str.strip(), e.cik.astype(int)))
        ck = pd.to_numeric(c.cik, errors='coerce')
        fund = fund & ~pd.Series([(t, int(k)) in keys if k == k else False for t, k in zip(c.ticker, ck)], index=c.index)
        c['state'] = c.state.where(~(act & fund), FUND)
    # (after the fund override, so a fund month carries FUND) navigator-2 95a7a0a3 (12-23): one inactive month-end is not a delisting (the vendor's 2010-03-31 snap marks 740 of 7,031
    # active tickers inactive for that month only). A label ends at the SECOND consecutive inactive month-end, stamped by that
    # row (known then, never by looking ahead); the first inactive row carries the state before it. A new cik ends it at once.
    pa = act.groupby(c.ticker).shift()
    first_off = (~act) & (pa == True)
    c.loc[first_off, 'state'] = None
    c['state'] = c.groupby('ticker').state.ffill()
    ps = c.state.groupby(c.ticker).shift()
    c = c[(ps.isna() & act) | (ps.notna() & (c.state != ps))].copy()
    c['available_at'] = c.groupby('ticker').available_at.cummax()   # an END stamp never sorts before the state it ends
    c['cik'] = c.state.where(c.state != '~', None)
    return c[['ticker', 'cik', 'available_at', 'visible_at']]

def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')


def load(name, cols):
    v = pd.read_parquet(os.path.join(a.asof, name, 'versions.parquet'), columns=cols + ['available_at', 'visible_at', 'seq'])
    v['visible_at'] = ns(v.visible_at); v['available_at'] = ns(v.available_at)
    v = v[v.visible_at < SENTINEL]
    if a.cut: v = v[v[a.notion] <= ns(pd.Series([a.cut])).iloc[0]]
    return v


# ---------- inputs
_ctc = pq.read_schema(os.path.join(a.asof, 'cik_ticker_monthend_pit_v1', 'versions.parquet')).names
ct = load('cik_ticker_monthend_pit_v1', ['snap', 'ticker', 'cik', 'composite_figi', 'active', 'available_basis'] + [c for c in ('vendor_type', 'vendor_fund_name') if c in _ctc])
ct['cik'] = pd.to_numeric(ct.cik, errors='coerce').astype('Int64').astype('string').astype(object).where(lambda x: x.notna(), None)
sic = load('sic_by_cik_pit_v1', ['cik', 'sic'])
sic['cik'] = pd.to_numeric(sic.cik, errors='coerce').astype('Int64').astype('string').astype(object).where(lambda x: x.notna(), None)

# ---------- cs_universe_v1
snap_stamp = ct.groupby('snap')[['available_at', 'visible_at']].max()
urows = []
for u, figs in UNIVERSES.items():
    for f in figs:
        h = ct[ct.composite_figi == f].sort_values(['snap', 'ticker']).drop_duplicates('snap').set_index('snap')
        prev = None
        for sn in snap_stamp.index:
            if sn in h.index:
                cur, av, vi = (True, h.ticker[sn]), h.available_at[sn], h.visible_at[sn]
            elif prev is not None:
                cur, av, vi = (False, prev[1]), snap_stamp.available_at[sn], snap_stamp.visible_at[sn]
            else:
                continue
            if cur != prev:
                urows.append(dict(universe=u, figi=f, ticker=cur[1], member=cur[0], available_at=av, inputs_visible_at=vi)); prev = cur
U = pd.DataFrame(urows, columns=UCOLS)
for u, d in LIST_FLOOR.items():   # rows before the floor collapse to each FIGI's last state, stamped at the floor
    t = pd.Timestamp(d, tz='America/New_York').value; m = U.universe == u
    for col in ('available_at', 'inputs_visible_at'): U.loc[m, col] = U.loc[m, col].clip(lower=t)
U = U.drop_duplicates(['universe', 'figi', 'available_at'], keep='last')
if a.cut: U = U[U['inputs_visible_at' if a.notion == 'visible_at' else 'available_at'] <= ns(pd.Series([a.cut])).iloc[0]]

def finish(df, key, out, post=None):
    df = df.copy()
    for col in ('available_at', 'inputs_visible_at'): df[col] = pd.to_datetime(df[col].astype('int64'), utc=True).astype('datetime64[ns, UTC]')
    assert not df.duplicated(key).any(), f'{out}: duplicate key'
    if a.cut:   # gate rebuild: never touch the stored file
        df = post(df) if post else df; df.sort_values(key).reset_index(drop=True).to_parquet(out, index=False); return df
    if os.path.exists(out) and not (a.restate and os.path.basename(out).startswith('ticker_sector_pit_v1')):
        old = pd.read_parquet(out); old = old[[c for c in df.columns if c in old.columns]]   # a column added since (GRP) is recomputed by post
        m = old.merge(df, on=key, how='left', suffixes=('_o', ''), indicator=True)
        if (m._merge != 'both').any(): sys.exit(f'REFUSED {out}: {int((m._merge != "both").sum())} stored rows not in the new derivation')
        for col in [x for x in old.columns if x not in key]:
            p, q = m[col + '_o'].astype('object'), m[col].astype('object'); bad = ~((p == q) | (p.isna() & q.isna()))
            if bad.any(): sys.exit(f'REFUSED {out}: column {col} differs on {int(bad.sum())} stored rows')
        add = df.merge(old[key], on=key, how='left', indicator=True); add = add[add._merge == 'left_only'][list(df.columns)]
        newc = [x for x in df.columns if x not in old.columns and x not in GRP]   # a column added since: stored rows take the derivation's value
        if newc: old = old.merge(df[key + newc], on=key, how='left')
        df = pd.concat([old, add], ignore_index=True); print(os.path.basename(out), 'append-only: kept', len(old), 'added', len(add), 'new cols', newc)
    if post: df = post(df)
    df = df.sort_values(key).reset_index(drop=True)
    df.to_parquet(out + '.part', index=False); os.replace(out + '.part', out); return df


sfx = '' if not a.cut else f'.cut-{a.notion}-{a.cut.replace(":", "")}'
if a.only_universe:
    U = finish(U, ['universe', 'figi', 'available_at'], os.path.join(a.out_dir, f'cs_universe_v1{sfx}.parquet'))
    print('cs_universe rows', len(U), U.universe.value_counts().to_dict(), '| cut', a.cut, a.notion if a.cut else ''); sys.exit(0)


# ---------- ticker_sector_pit_v1: ETFs, then stocks
def sector_rows(ct, filled=frozenset()):
    """The sector rows (SCOLS, one per ticker x available_at) of one set of ticker -> cik rows."""
    e_rows = []
    for t, sec in ETF_SECTOR.items():
        h = ct[ct.composite_figi == FIGI[t]].sort_values(['visible_at', 'snap'])
        for tk, g in h.groupby('ticker'):
            r = g.iloc[0]
            e_rows.append(dict(ticker=tk, cik=r.cik, sic=None, sic_major_group=None, sic_division=None, etf_stated_sector=sec,
                               sector_source='etf_stated', available_at=r.available_at, inputs_visible_at=r.visible_at))
    E = pd.DataFrame(e_rows, columns=SCOLS)
    # ---------- stocks: cik changes per ticker x SIC changes per cik
    c = stock_states(ct, filled)
    c['end_av'] = c.groupby('ticker').available_at.shift(-1)
    s = sic.sort_values(['cik', 'available_at', 'seq']).drop_duplicates(['cik', 'available_at'], keep='last')
    s = s[s.sic != s.groupby('cik').sic.shift()][['cik', 'sic', 'available_at', 'visible_at']].rename(columns={'available_at': 's_av', 'visible_at': 's_vi'})
    j = c.merge(s, on='cik', how='inner')
    j = j[j.end_av.isna() | (j.s_av < j.end_av)]
    first = j[j.s_av <= j.available_at].sort_values('s_av').groupby(['ticker', 'available_at']).tail(1)
    # a cik interval with no SIC in force at its start ENDS the previous label (quantum-reviewer c0ad4ec: FB kept Meta's 7370 after the
    # ProShares ETF took FB 2025-06): a null-sector row at the interval start, stamped by the cik-map row alone
    none = c.merge(first[['ticker', 'available_at']].assign(_h=1), on=['ticker', 'available_at'], how='left')
    none = none[none._h.isna()].assign(sic=None, s_av=none.available_at, s_vi=none.visible_at)[list(first.columns)]
    st = pd.concat([first, none, j[j.s_av > j.available_at]])
    st['av'] = st[['available_at', 's_av']].max(axis=1); st['vi'] = st[['visible_at', 's_vi']].max(axis=1)
    st = st.sort_values(['ticker', 'av', 'vi'])[['ticker', 'cik', 'sic', 'av', 'vi']].rename(columns={'av': 'available_at', 'vi': 'inputs_visible_at'})
    sk = st.sic.where(st.sic.notna(), '~'); kk = st.cik.where(st.cik.notna(), '~')
    st = st[(sk != sk.groupby(st.ticker).shift()) | (kk != kk.groupby(st.ticker).shift())]
    st = st[st.sic.notna() | (st.sic.notna().astype(int).groupby(st.ticker).cumsum() > 0)]   # leading null rows end nothing: drop them
    st['sic_major_group'] = st.sic.astype(str).str[:2].where(st.sic.notna(), None);   # a null-sector row: None, not 'No' ('None'[:2] under host pandas 2.x refused 1764 stored rows; the k8s image already gave None)
    st['sic_division'] = st.sic.map(division)
    st['etf_stated_sector'] = None; st['sector_source'] = st.cik.map(lambda x: 'delisted' if x == END else 'vendor_fund' if x == FUND else 'sic')
    st['cik'] = st.cik.where(~st.cik.isin([END, FUND]), None)
    e0 = E.groupby('ticker').available_at.min()
    st = st[~(st.ticker.map(e0).notna() & (st.available_at >= st.ticker.map(e0)))]
    S = pd.concat([st[SCOLS], E], ignore_index=True)
    S = S.sort_values(['ticker', 'available_at', 'inputs_visible_at']).drop_duplicates(['ticker', 'available_at'], keep='last')
    return S


_bf = ct[ct.available_basis.eq(BACKFILL)]
S = sector_rows(ct); P0 = sector_rows(ct[ct.available_basis.ne(BACKFILL)], frozenset(zip(_bf.ticker, _bf.snap)))
# P0 = the rows that need no backfilled mapping row, kept as they are; a row only S holds, or holds with another value, is tagged
_v = [c for c in SCOLS if c != 'inputs_visible_at']; _n = lambda d: d[_v].astype(object).where(d[_v].notna(), None)
_p, _s = set(_n(P0).itertuples(index=False, name=None)), list(_n(S).itertuples(index=False, name=None))
_k = set(zip(P0.ticker, P0.available_at)); _only = [x not in _p for x in _s]
_clash = [o and (x[0], x[_v.index('available_at')]) in _k for o, x in zip(_only, _s)]
if any(_clash): sys.exit(f'REFUSED ticker_sector_pit_v1: {sum(_clash)} rows differ in value with and without backfill_next_snap mapping rows, e.g. {S[_clash].ticker.tolist()[:5]}')
S = pd.concat([P0.assign(_b='store'), S[_only].assign(_b='store_backfill_next_snap')], ignore_index=True).sort_values(['ticker', 'available_at'])

# ---------- etf_stated_factor: ETF names from ticker_snapshots_monthend (type ETF), a version per ticker where the stated factor
# changes. available_at = the cik_ticker_monthend_pit_v1 / selection_ranks_v1 rule (quantum-data 4af2f79f): a snap backfilled before
# fetched_at existed is the vendor's record of that date, available snap+1d 00:00 ET (available_basis modelled_snap+1d); a snap
# fetched live is max(that, fetched_at) (available_basis fetched). inputs_visible_at = the file's own available_at (when the row
# really existed here: 2026-11-02 09:02 ET for every snap through 2026-10-31). --cut filters on the chosen notion.
tsm = pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ticker_snapshots_monthend.parquet',
                      columns=['snap', 'ticker', 'name', 'type', 'fetched_at', 'available_at'])
tsm = tsm[tsm.type == 'ETF'].copy(); tsm['vis'] = ns(tsm.available_at)
_m = ns((pd.to_datetime(tsm.snap).dt.normalize() + pd.Timedelta(days=1)).dt.tz_localize('America/New_York'))
_f = pd.to_datetime(tsm.fetched_at, utc=True)
tsm['available_at'] = pd.concat([_m, ns(_f.fillna(pd.Timestamp(0, tz='UTC')))], axis=1).max(axis=1)
tsm['basis'] = _f.isna().map({True: 'modelled_snap+1d', False: 'fetched'})
if a.cut: tsm = tsm[tsm['vis' if a.notion == 'visible_at' else 'available_at'] <= ns(pd.Series([a.cut])).iloc[0]]
names = tsm[['name']].drop_duplicates(); names['f'] = names.name.map(etf_factor)
_sr = size_rules(); names['z'] = names.name.map(lambda n: etf_size(n, _sr))   # etf_stated_size (quantum-data 39ed654a)
tsm = tsm.merge(names, on='name', how='left').sort_values(['ticker', 'snap'])
F = tsm.groupby(['ticker', 'available_at'], as_index=False).last()[['ticker', 'available_at', 'f', 'z', 'vis', 'basis']]   # snaps sharing one stamp: newest snap wins
F['f'] = F.f.fillna('-'); F['z'] = F.z.fillna('-')   # '-' = nothing stated (ends a previous value)
F = F[F.f.ne(F.groupby('ticker').f.shift().fillna('-')) | F.z.ne(F.groupby('ticker').z.shift().fillna('-'))]   # a version where the value changes; a first '-' writes nothing (null is the default)
# merge the two per-ticker timelines: a row at every change of either; each row carries the sector fields and the factor in force
k = pd.concat([S[['ticker', 'available_at']], F[['ticker', 'available_at']]]).drop_duplicates()
M = k.merge(S, on=['ticker', 'available_at'], how='left').merge(F, on=['ticker', 'available_at'], how='left')
sk = set(zip(S.ticker, S.available_at)); M['_s'] = [x in sk for x in zip(M.ticker, M.available_at)]
M = M.sort_values(['ticker', 'available_at']).reset_index(drop=True)
li = pd.Series(M.index.where(M._s), index=M.index).groupby(M.ticker).ffill()   # factor-only row: copy the newest sector row before it
for c in [c for c in SCOLS if c not in ('ticker', 'available_at', 'inputs_visible_at')]:   # (a null-sector row stays null: no skip-over)
    M.loc[~M._s, c] = [M.at[int(i), c] if pd.notna(i) else None for i in li[~M._s]]
M['etf_stated_factor'] = M.f.groupby(M.ticker).ffill().replace('-', None)
M['etf_stated_size'] = M.z.groupby(M.ticker).ffill().replace('-', None)
M.loc[~M._s, 'inputs_visible_at'] = M.loc[~M._s, 'vis']   # factor-only row: when the snapshot row really existed here
M['available_basis'] = M.basis.where(~M._s, M._b)   # 'store*': a sector row stamped by its versions-store inputs
_fb = [pd.notna(i) and M.at[int(i), '_b'] == 'store_backfill_next_snap' for i in li[~M._s]]; print('factor-only rows on a backfilled label', sum(_fb))
S = M[SCOLS + ['etf_stated_factor', 'etf_stated_size', 'available_basis']]


U = finish(U, ['universe', 'figi', 'available_at'], os.path.join(a.out_dir, f'cs_universe_v1{sfx}.parquet'))
GICS_CODE = {'Energy': 10, 'Materials': 15, 'Industrials': 20, 'Consumer Discretionary': 25, 'Consumer Staples': 30, 'Health Care': 35,
             'Financials': 40, 'Information Technology': 45, 'Communication Services': 50, 'Utilities': 55, 'Real Estate': 60}


def grp_gics(df):
    """grp() plus gics_proxy_sector / gics_proxy_sector_code (navigator-1 581c5d1a, 12-23). review9/10 (navigator-2 12-23, ddb2e74b,
    3fac5494; plan:P20): gics_proxy_sector = sector_pit.apply_rules, i.e. RULE 1 (SIC 6798 by the company's as-filed real estate vs mortgage
    loans and securities, QFC_REIT_FACTS from reit_assets_asfiled.py) and RULE 2 (ONE fixed table of corrected SIC codes from every
    company held in any SPDR / Vanguard sector-fund snapshot, tickers mapped to ours, a sector with no Vanguard fund in the store
    voted by SPDR-held companies only; QFC_FUND_HOLDINGS = sector_pit.py dump-holdings). Both inputs are
    REQUIRED (no silent fallback to the plain SIC proxy). QF_TAXONOMY_DIR = the refdata-scripts the rules come from."""
    sys.path.insert(0, os.environ.get('QF_TAXONOMY_DIR', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline/refdata-scripts'))
    import sector_pit
    need = {k: os.environ.get(k) for k in ('QFC_REIT_FACTS', 'QFC_FUND_HOLDINGS', 'QFC_SIC_CORRECTION_TABLE', 'QFC_SIC_CORRECTION_TABLE_SHA')}
    miss = [k for k, v in need.items() if not v or (k != 'QFC_SIC_CORRECTION_TABLE_SHA' and not os.path.exists(v))]
    if miss: sys.exit(f'REFUSED: sector rule inputs missing: {miss}')
    # review11 (navigator-2, plan:P20): RULE 2 reads the ACCEPTED table, pinned by path + sha; any other sha is refused. A new table
    # goes live only as a new data_revision on the reviewer's word. The table recomputed from today's holdings is a REPORT only.
    pinned = sector_pit.load_pinned_table(need['QFC_SIC_CORRECTION_TABLE'], need['QFC_SIC_CORRECTION_TABLE_SHA'])
    df = grp(df)
    cut = ns(pd.Series([a.cut])).iloc[0] if a.cut else None
    df, n, rt, table, comp = sector_pit.apply_rules(df, pd.read_parquet(need['QFC_REIT_FACTS']), pd.read_parquet(need['QFC_FUND_HOLDINGS']),
                                                     cut, a.notion, pinned=pinned)
    df['gics_proxy_sector_code'] = df.gics_proxy_sector.map(GICS_CODE).astype('Int64')
    rt.to_parquet(os.path.join(a.out_dir, f'reit_timeline{sfx}.parquet'), index=False)
    used = os.path.join(a.out_dir, f'sic_correction_table{sfx}.parquet')   # the pinned bytes, verbatim: the table RULE 2 used
    if not (os.path.exists(used) and os.path.samefile(used, need['QFC_SIC_CORRECTION_TABLE'])):
        shutil.copyfile(need['QFC_SIC_CORRECTION_TABLE'], used + '.part'); os.replace(used + '.part', used)
    table.to_parquet(os.path.join(a.out_dir, f'sic_correction_table.recomputed{sfx}.parquet'), index=False)
    comp.to_parquet(os.path.join(a.out_dir, f'sic_correction_companies.recomputed{sfx}.parquet'), index=False)
    pf = pinned[1]; diff = sorted(set(pf.loc[pf.corrected_sector.notna(), 'sic'].astype(str)) ^ set(table.loc[table.corrected_sector.notna(), 'sic'].astype(str)))
    print('sector rules (review11):', n, '| reit timeline', len(rt), 'rows on', rt.cik.nunique(), 'ciks | RULE 2 pinned table',
          need['QFC_SIC_CORRECTION_TABLE'], need['QFC_SIC_CORRECTION_TABLE_SHA'][:12], int(pf.corrected_sector.notna().sum()), 'corrected,',
          'data_revision', pf.data_revision.iat[0] if len(pf) else None, '| recomputed (REPORT only)',
          int(table.corrected_sector.notna().sum()), 'corrected, data_revision', table.data_revision.iat[0] if len(table) else None,
          '| corrected codes differing', diff, flush=True)
    return df


S = finish(S, ['ticker', 'available_at'], os.path.join(a.out_dir, f'ticker_sector_pit_v1{sfx}.parquet'), post=grp_gics)
print('cs_universe rows', len(U), '| ticker_sector rows', len(S), 'tickers', S.ticker.nunique(), S.sector_source.value_counts().to_dict(),
      '| cut', a.cut, a.notion if a.cut else '')
