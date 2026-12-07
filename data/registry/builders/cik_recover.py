#!/usr/bin/env python3
"""Recover the CIK that held a ticker at a month-end snap, for rows the CIK gate nulled (navigator-8 8e6a2995; quantum-navigator 12-07; plan:P20).

The vendor's historical snapshots carry today's CIK back-dated (DIS 2003 shows 0001744489, first EDGAR filing 2018-06-25); monthend_fill
nulls it. Here a replacement is taken from EDGAR names (sec_cik_names.parquet: current + formerNames with from/to; builders/sec_first_filing.py).
Candidate CIK for a row (snap, ticker, name):
  - one of its EDGAR names is a token prefix of the snap name covering >= half the snap name's tokens (security words dropped: COM STK, ADR ...)
  - that name's from/to range COVERS the snap date (current name: from = the last former name's to)
  - it is OPERATING by the snap: its first periodic report (10-K/10-Q/20-F/40-F/N-CSR/NPORT-P...) or first exchange registration (8-A12B/12G,
    8-K12B/12G3) is ON OR BEFORE the snap (operating_from; quantum-navigator 12-07), its last filing >= snap - 120 days, >= 5 filings, not the gated CIK
Fill on a unique candidate (cik_basis 'unique') or one with >= 5x the filings of the next ('dominant'); otherwise leave null.
Both point-in-time conditions are re-checked on the output and the build FAILS on any violation (quantum-navigator 12-07).
Usage as a module: recover(rows) -> rows + rec_cik, rec_how.  CLI: cik_recover.py GATED.tsv OUT.tsv (report run)."""
import os, re, sys, pandas as pd

O = os.environ.get('SEC_FIRST_FILING_DIR') or '/mnt/overflow/massive/sec_first_filing/'
SUF = {'INC', 'CO', 'CORP', 'LTD', 'PLC', 'LP', 'LLC', 'THE', 'COMPANY', 'CORPORATION', 'INCORPORATED', 'LIMITED', 'HOLDING', 'HOLDINGS', 'GROUP',
       'SA', 'NV', 'AG', 'TRUST', 'DE', 'NEW', 'CL', 'A', 'B', 'COM', 'SHS', 'CLASS', 'COMMON', 'STOCK', 'ORD', 'ADR', 'SPONSORED', 'N', 'V'}
DESC = {'COMMON', 'COM', 'STK', 'STOCK', 'SER', 'SERIES', 'CLASS', 'CL', 'A', 'B', 'C', 'SHS', 'SH', 'ADR', 'ADS', 'SPONSORED', 'AMERICAN',
        'DEPOSITARY', 'DEPOSITORY', 'DEP', 'SHARES', 'WTS', 'WT', 'WARRANT', 'WARRANTS', 'UNIT', 'UNITS', 'NEW', 'ORDINARY', 'ORD', 'PAR', 'VALUE',
        'USD', 'VOTING', 'REDEEMABLE', 'PFD', 'PREFERRED'}


def core(s):
    if not isinstance(s, str): return None
    s = s.upper(); s = re.sub(r'/[A-Z]{2,3}/?\s*$', '', s); s = re.sub(r'\(THE\)', '', s); s = s.replace('&', ' AND ')
    t = [w for w in re.sub(r'[^A-Z0-9 ]', ' ', s).split() if w]
    while t and t[-1] in SUF: t.pop()
    while t and t[0] == 'THE': t.pop(0)
    return ' '.join(t) or None


def snap_core(nm):
    if not isinstance(nm, str): return None
    pre = nm.split('-')[0] if '-' in nm and len(re.sub(r'[^A-Za-z ]', ' ', nm.split('-')[0]).split()) >= 2 else nm
    c = core(pre)
    return ' '.join(w for w in (c or '').split() if w not in DESC) or c


def operating_from(f):
    """First date a CIK is an operating registrant: min(first periodic report, first 8-A12B/12G/8-K12B/12G3). NaT if neither: registration-only
    shells (DIS holdco 1744489 before 2019-03-20) and non-issuer CIKs the vendor attaches (13F filers, advisers: AAC -> Renaissance Technologies)."""
    return pd.concat([pd.to_datetime(f.first_periodic_date), pd.to_datetime(f.first_listing_date)], axis=1).min(axis=1)


def edgar_names():
    n = pd.read_parquet(O + 'sec_cik_names.parquet')
    f = pd.read_parquet(O + 'sec_first_filing.parquet', columns=['cik', 'first_filing_date', 'last_filing_date', 'n_filings', 'first_periodic_date', 'first_listing_date'])
    n['core'] = n.name.map(core); n = n[n.core.notna()].copy()
    n['nf'] = pd.to_datetime(n.name_from, errors='coerce'); n['nt'] = pd.to_datetime(n.name_to, errors='coerce')
    lastto = n[n.kind == 'former'].groupby('cik').nt.max(); cur = n.kind == 'current'
    n.loc[cur, 'nf'] = n.loc[cur, 'cik'].map(lastto); n.loc[cur, 'nt'] = pd.Timestamp('2100-01-01')
    n['nf'] = n.nf.fillna(pd.Timestamp('1900-01-01')); n['nt'] = n.nt.fillna(pd.Timestamp('2100-01-01'))
    n = n.merge(f, on='cik'); n['ff'] = operating_from(n);   # ff = operating_from, not the first filing of any kind
    n['lf'] = pd.to_datetime(n.last_filing_date)
    n['k2'] = n.core.str.split().str[:2].str.join(' ')
    return n


def recover(rows, n=None):
    """rows: DataFrame with snap (datetime), name, cik (the gated vendor cik, str). Returns a copy with rec_cik (10-digit str|None), rec_how."""
    n = edgar_names() if n is None else n
    byk = {k: v for k, v in n.groupby('k2')}
    g = rows.copy(); g['_core'] = g.name.map(snap_core)
    g['_gcik'] = pd.to_numeric(g.cik, errors='coerce'); g['_i'] = range(len(g))
    # name candidates per distinct snap core (independent of the snap), then the date conditions vectorised over (row, candidate)
    L = []
    for c in g._core.dropna().unique():
        toks = c.split(); cand = byk.get(' '.join(toks[:2]))
        if cand is None: continue
        ok = cand.core.map(lambda e: (e == c) or (len(e.split()) >= 2 and toks[:len(e.split())] == e.split() and len(e.split()) >= 0.5 * len(toks)))
        if ok.any(): L.append(cand.loc[ok, ['cik', 'nf', 'nt', 'ff', 'lf', 'n_filings']].assign(_core=c))
    how = pd.Series('no EDGAR name match', index=g._i); how[g._i[g._core.isna()].values] = 'no snap name'
    out = pd.Series([None] * len(g), index=g._i, dtype=object)
    if L:
        L = pd.concat(L, ignore_index=True)
        m = g[['_i', '_core', 'snap', '_gcik']].merge(L, on='_core')
        how[m._i.unique()] = 'no CIK in window'
        m = m[(m.cik != m._gcik) & (m.nf <= m.snap) & (m.snap <= m.nt) & m.ff.notna() & (m.ff <= m.snap) & (m.lf >= m.snap - pd.Timedelta(days=120)) & (m.n_filings >= 5)]
        u = m.groupby(['_i', 'cik']).n_filings.max().reset_index().sort_values(['_i', 'n_filings'], ascending=[True, False])
        u['r'] = u.groupby('_i').cumcount(); top = u[u.r == 0].set_index('_i'); sec = u[u.r == 1].set_index('_i').n_filings
        cnt = u.groupby('_i').size()
        for i_, row in top.iterrows():
            if cnt[i_] == 1: out[i_] = int(row.cik); how[i_] = 'unique'
            elif row.n_filings >= 5 * sec[i_]: out[i_] = int(row.cik); how[i_] = 'dominant'
            else: how[i_] = 'ambiguous'
    out = out.values; how = how.values
    g['rec_cik'] = [None if x is None else '%010d' % x for x in out]; g['rec_how'] = how
    check(g, n)
    return g.drop(columns=['_core', '_gcik', '_i'])


def check(g, n):
    """Build gate (quantum-navigator 12-07): every recovered cik must (a) have an EDGAR name whose from/to covers the snap and is a match for the
    snap name, and (b) be operating (operating_from) on or before the snap. Any violation fails the build."""
    r = g[g.rec_cik.notna()]
    if r.empty: return
    ff = {k: v for k, v in zip(n.cik, n.ff) if pd.notna(v)}
    late = [(s, c) for s, c in zip(r.snap, r.rec_cik) if not (ff.get(int(c)) is not None and ff[int(c)] <= s)]
    nm = n[['cik', 'core', 'nf', 'nt']]
    j = r[['snap', '_core', 'rec_cik']].assign(cik=r.rec_cik.astype(int)).merge(nm, on='cik')
    j = j[(j.nf <= j.snap) & (j.snap <= j.nt) & [(e == c) or (c or '').split()[:len(e.split())] == e.split() for e, c in zip(j.core, j._core)]]
    cover = set(zip(j.snap, j.rec_cik))
    nocover = [(s, c) for s, c in zip(r.snap, r.rec_cik) if (s, c) not in cover]
    if late or nocover:
        sys.exit(f'cik_recover gate FAILED: not operating by snap {len(late)} {late[:5]}; no name covering snap {len(nocover)} {nocover[:5]}')
    print('cik_recover gate ok: recovered', len(r), '(operating <= snap, matched name covers snap)', flush=True)


if __name__ == '__main__':
    import pyarrow.dataset as ds
    REF = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), 'refdata') + '/'
    g = pd.read_csv(sys.argv[1], sep='\t', dtype={'cik': str}); g['snap'] = pd.to_datetime(g.snap)
    sn = pd.read_parquet(REF + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'name']); sn['snap'] = pd.to_datetime(sn.snap)
    g = recover(g.merge(sn, on=['snap', 'ticker'], how='left'))
    b = ds.dataset(REF + 'stock_day_aggs_adj.parquet').to_table(columns=['date', 'ticker', 'c', 'v'], filter=ds.field('ticker').isin(sorted(set(g.ticker)))).to_pandas()
    b['m'] = pd.to_datetime(b.date).dt.to_period('M'); b['dv'] = b.c * b.v
    g['m'] = g.snap.dt.to_period('M'); g = g.join(b.groupby(['ticker', 'm']).dv.sum(), on=['ticker', 'm']); g['bar_month'] = g.dv.notna()
    g.drop(columns=['m']).to_csv(sys.argv[2], sep='\t', index=False)
    nul = g[g.rec_cik.isna()]
    print('gated', len(g), 'recovered', int(g.rec_cik.notna().sum()), g.rec_how.value_counts().to_dict())
    print('still null with a bar that month', int(nul.bar_month.sum()), 'tickers', nul[nul.bar_month].ticker.nunique())
