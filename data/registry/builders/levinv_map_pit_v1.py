#!/usr/bin/env python3
"""levinv_map_pit_v1: levered / inverse ETP -> signed leverage, the underlying ticker its name states, whether it is still listed,
and the instrument its returns track, point in time.
quantum-navigator ASSIGN 12-22 ead177f2 (Ben #quantum-navigator 22:33: a data task; from the fund's own reference, no paid data:
ETF Global levered_amount is 403 not entitled). quantum-data/p1pb. Restated 12-22 for navigator 73b3f9ee (ended funds never
closed; index-named funds had no underlying; 'Ultra QQQ Equal Weight' mapped to QQQ). plan:P20

Inputs are versions stores only (provenance derived_asof): levinv_etfs_splice_v1 (a full membership snapshot per date: monthly to
2026-11, daily after), cik_ticker_monthend_pit_v1, total_returns_daily_v1 (ret_px), dollar_volume_rank_pit_v1 (ETF list). A row is
computed at one splice snapshot S from rows visible by S's visible_at; inputs_visible_at = the newest input row it used.

Out (latest_per [ticker]): ticker, name, class, multiplier, direction (+1 / -1), leverage (= direction * multiplier),
  underlying_ticker, live, proxy_ticker, proxy_beta, proxy_corr, proxy_n, rule, available_at, inputs_visible_at.
  rule: explicit_x | ultrapro (3) | ultra (2) | double (2) | triple (3) | plain (1) | not_levinv (leverage null) | unparsed (null).
  live: the ticker is in snapshot S. The first snapshot without it writes a live=false version (other fields as last listed); a
    later snapshot with it again writes live=true. A point read wanting listed funds filters live.
  proxy_ticker: the instrument whose daily ret_px best explains the fund's over the last FIT_N sessions visible at S: highest
    |corr| over the ETFs in dollar_volume_rank_pit_v1 (newest ETF list visible by S, levered/inverse funds excluded) plus the
    name's own ticker; ties within TIE of |corr| go to the higher dollar-volume rank. Kept only if |corr| >= MIN_CORR and at least
    MIN_N common sessions, else null (and always null before the ETF list starts, 2024-01-02). proxy_beta = OLS slope of fund on
    proxy, proxy_corr = signed corr, proxy_n = sessions used. For an index fund (SOXL: ICE Semiconductor) it is the ETF standing in
    for the index (SOXX); it is never written into underlying_ticker.
  underlying_ticker: an all-caps token of the name that is a ticker in cik_ticker_monthend_pit_v1 (not the fund's own), kept only
    when nothing contradicts it: if the fund has a proxy, the token must have returns and its |corr| be within TOKEN_SLACK of the
    best candidate's; with no proxy (no returns, or before 2024-01-02) the token stands as the name states it.
    'Ultra QQQ Equal Weight' tracks an equal-weight basket, so QQQ is dropped there and the proxy names the basket.
  A version is written when any derived value or the name changes (proxy_beta/corr/n are measurements and alone never version).
Usage: levinv_map_pit_v1.py [--asof DIR] [--cut ISO_T [--notion visible_at|available_at]] [--out-dir DIR]"""
import argparse, os, re, sys
import numpy as np, pandas as pd, pyarrow.dataset as ds

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof'); ap.add_argument('--cut')
ap.add_argument('--notion', default='visible_at', choices=['visible_at', 'available_at'])
ap.add_argument('--out-dir', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); a = ap.parse_args()
SENTINEL = 4_000_000_000_000_000_000
FIT_N, MIN_N, MIN_CORR, TIE, TOKEN_SLACK = 60, 40, 0.90, 0.002, 0.01
COLS = ['ticker', 'name', 'class', 'multiplier', 'direction', 'leverage', 'underlying_ticker', 'live', 'proxy_ticker', 'proxy_beta',
        'proxy_corr', 'proxy_n', 'rule', 'available_at', 'inputs_visible_at']
TERM = re.compile(r'\b(short|mid|medium|long)[- ]?(term|duration|maturity|dated)\b', re.I)
NOT_LEVINV = re.compile(r'long\s*/\s*short|short\s+(?:[\w-]+\s+){0,3}(?:municipal|muni|income|duration|credit|tax-free)|'
                        r'option income|covered call|tail risk|hedged', re.I)
INV = re.compile(r'\b(short|bear|inverse|ultrashort)\b|-\s*\d(?:\.\d+)?\s*x\b', re.I)
STOP = {'ETF', 'ETN', 'ETNS', 'ETV', 'ETFS', 'DB', 'MSCI', 'SPDR', 'USD', 'US', 'UBS', 'ETRACS', 'ESG', 'REIT', 'VIX', 'VSTOXX', 'AXS',
        'REX', 'II', 'III', 'IV', 'LLC', 'INC', 'TR', 'FT', 'PLC', 'LP', 'NYSE', 'FANG', 'BTC', 'ETH', 'IPATH', 'MAX', 'NASDAQ', 'AI',
        'CS', 'RBB', 'JPM', 'GS', 'ETP', 'S', 'P', 'A', 'B', 'X', 'T', 'NY', 'EUR', 'JPY', 'GBP', 'CAD', 'CHF', 'AUD', 'EM', 'EAFE', 'FTSE'}
CUT = None


def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')


def load(name, cols, filt=None):
    v = ds.dataset(os.path.join(a.asof, name, 'versions.parquet')).to_table(
        columns=cols + ['available_at', 'visible_at', 'seq'], filter=filt).to_pandas()
    v['visible_at'] = ns(v.visible_at); v['available_at'] = ns(v.available_at)
    v = v[v.visible_at < SENTINEL]
    if CUT is not None: v = v[(v.visible_at if a.notion == 'visible_at' else v.available_at) <= CUT]
    return v


def parse(name, cls):
    if name is None or pd.isna(name): return None, None, 'unparsed'
    s = str(name)
    if NOT_LEVINV.search(s): return None, None, 'not_levinv'
    core = TERM.sub(' ', s); low = core.lower()
    m = re.search(r'(-?\s*\d+(?:\.\d+)?)\s*x\b', low)
    if m: k, rule = abs(float(m.group(1).replace(' ', ''))), 'explicit_x'
    elif 'ultrapro' in low: k, rule = 3.0, 'ultrapro'
    elif 'triple' in low: k, rule = 3.0, 'triple'
    elif re.search(r'\bultra', low): k, rule = 2.0, 'ultra'
    elif 'double' in low: k, rule = 2.0, 'double'
    else: k, rule = None, None
    neg = bool(INV.search(core))
    if k is None:
        if neg: return 1.0, -1, 'plain'
        if cls == 'vol' or re.search(r'\blong\b', low): return 1.0, 1, 'plain'
        return None, None, 'unparsed'
    return k, (-1 if neg else 1), rule


def token(name, own, vis, first_vis):
    if name is None or pd.isna(name) or str(name) == str(name).upper(): return None
    for tok in re.findall(r'(?<![A-Za-z&.])([A-Z]{1,5})(?![A-Za-z&.])', str(name)):
        if tok in STOP or tok == own: continue
        fv = first_vis.get(tok)
        if fv is not None and fv <= vis: return tok
    return None


if a.cut: CUT = int(ns(pd.Series([a.cut])).iloc[0])
sp = load('levinv_etfs_splice_v1', ['date', 'ticker', 'name', 'class'])
sp = sp[sp.ticker != '__planted__']
for _f in (sp,):
    _f['date'] = pd.to_datetime(_f.date).dt.tz_localize(None) if pd.to_datetime(_f.date).dt.tz is not None else pd.to_datetime(_f.date)
ct = load('cik_ticker_monthend_pit_v1', ['ticker'])
first_vis = ct.groupby('ticker').visible_at.min()
dv = load('dollar_volume_rank_pit_v1', ['date', 'type', 'rank', 'ticker'], ds.field('type') == 'ETF')
dv['date'] = pd.to_datetime(dv.date).dt.tz_localize(None) if pd.to_datetime(dv.date).dt.tz is not None else pd.to_datetime(dv.date)
dv_vis = dv.groupby('date').visible_at.max().sort_index()
levset = set(sp.ticker)
toks = {t for n in sp.name.dropna().unique() for t in re.findall(r'(?<![A-Za-z&.])([A-Z]{1,5})(?![A-Za-z&.])', str(n))}
want = sorted(levset | set(dv.ticker) | (toks - STOP))
tr = load('total_returns_daily_v1', ['ticker', 'date', 'ret_px', 'version'],
          (ds.field('ticker').isin(want)) & (ds.field('date') >= pd.Timestamp('2023-09-01')))
tr['date'] = pd.to_datetime(tr.date).dt.tz_localize(None) if hasattr(pd.to_datetime(tr.date).dt,'tz') and pd.to_datetime(tr.date).dt.tz is not None else pd.to_datetime(tr.date)
tr = tr[tr.ret_px.notna()].sort_values(['ticker', 'date', 'visible_at']).drop_duplicates(['ticker', 'date'], keep='first')
print('inputs: splice', len(sp), 'snapshots', sp.date.nunique(), '| dv ETF dates', len(dv_vis), '| ret rows', len(tr), flush=True)

snaps = sp.groupby('date').visible_at.max().sort_index()
prev, rows = {}, []        # prev: ticker -> last emitted signature dict
for S, V in snaps.items():
    cur = sp[sp.date == S].sort_values(['ticker', 'visible_at', 'seq']).drop_duplicates('ticker', keep='last')
    # ---- fit panel for this snapshot: ret rows visible by V, last FIT_N dates; pairwise-complete corr/beta as matrix sums
    fit = {}
    dvd = dv_vis[dv_vis <= V]
    if len(dvd):
        dD = dvd.index[-1]; etf = dv[(dv.date == dD)].sort_values('rank')
        etf = etf[~etf.ticker.isin(levset)]; erank = dict(zip(etf.ticker, etf['rank']))
        t = tr[(tr.date <= S) & (tr.date > S - pd.Timedelta(days=FIT_N * 2))]; t = t[t.visible_at <= V]
        dates = np.sort(t.date.unique())[-FIT_N:]
        t = t[t.date.isin(dates)]
        P = t.pivot(index='date', columns='ticker', values='ret_px').astype(float)
        toks_now = {token(r.name, r.ticker, r.visible_at, first_vis) for r in cur.itertuples(index=False)} - {None}
        F = [x for x in cur.ticker if x in P.columns]
        C = [x for x in erank if x in P.columns] + sorted(x for x in toks_now if x in P.columns and x not in erank)
        if F and C:
            Y = P[F].to_numpy(); X = P[C].to_numpy(); My = ~np.isnan(Y); Mx = ~np.isnan(X)
            Y0 = np.where(My, Y, 0.0); X0 = np.where(Mx, X, 0.0); my = My.astype(float); mx = Mx.astype(float)
            n = my.T @ mx; sy = Y0.T @ mx; sx = my.T @ X0; syy = (Y0 ** 2).T @ mx; sxx = my.T @ (X0 ** 2); sxy = Y0.T @ X0
            with np.errstate(invalid='ignore', divide='ignore'):
                cov = sxy - sy * sx / n; vy = syy - sy ** 2 / n; vx = sxx - sx ** 2 / n
                corr = cov / np.sqrt(vy * vx); beta = cov / vx
            corr[(n < MIN_N) | ~np.isfinite(corr)] = np.nan
            fit = dict(F={f: i for i, f in enumerate(F)}, C=C, Ci={c: j for j, c in enumerate(C)}, corr=corr, beta=beta, n=n,
                       crank=np.array([erank.get(c, 0) for c in C]), isetf=np.array([c in erank for c in C]),
                       vis=int(max(t.visible_at.max(), dvd.iloc[-1])))
    for r in cur.itertuples(index=False):
        k, d, rule = parse(r.name, None if pd.isna(r[3]) else str(r[3]))
        tok = None if rule == 'not_levinv' else token(r.name, r.ticker, r.visible_at, first_vis)
        und, px, pb, pc, pn, ivis = tok, None, None, None, None, int(r.visible_at)
        if fit and r.ticker in fit['F']:
            i = fit['F'][r.ticker]; allow = fit['isetf'].copy()
            if tok is not None and tok in fit['Ci']: allow[fit['Ci'][tok]] = True
            ac = np.where(allow, np.abs(fit['corr'][i]), np.nan)
            if np.isfinite(ac).any():
                top = np.nanmax(ac); near = np.where(ac >= top - TIE)[0]
                j = near[np.argmin(fit['crank'][near])]          # tie: name token (rank 0), then the higher dollar-volume rank
                if top >= MIN_CORR:
                    px, pc, pb, pn = fit['C'][j], float(fit['corr'][i, j]), float(fit['beta'][i, j]), int(fit['n'][i, j])
                if tok is not None and top >= MIN_CORR:
                    # with a confirmed proxy the name's token must fit as well: no returns to test (XRP, CSI the index, EA the
                    # issuer of 'EA Bridgeway') or a worse fit than the best ('Ultra QQQ Equal Weight') -> not the underlying
                    tj = fit['Ci'].get(tok)
                    if tj is None or not np.isfinite(ac[tj]) or ac[tj] < top - TOKEN_SLACK: und = None
                ivis = max(ivis, fit['vis'])
        rec = dict(ticker=r.ticker, name=r.name, **{'class': r[3]}, multiplier=k, direction=d,
                   leverage=(k * d if k is not None and d is not None else None), underlying_ticker=und, live=True,
                   proxy_ticker=px, proxy_beta=pb, proxy_corr=pc, proxy_n=pn, rule=rule,
                   available_at=int(r.available_at), inputs_visible_at=ivis)
        sig = (rec['name'], rec['class'], rec['leverage'], und, True, px, rule)
        if prev.get(r.ticker, (None,))[0] != sig: rows.append(rec); prev[r.ticker] = (sig, rec)
    gone = [t for t, (sg, _) in prev.items() if sg[4] and t not in set(cur.ticker)]
    av = int(cur.available_at.max()) if len(cur) else int(V)
    for t in gone:
        rec = dict(prev[t][1]); rec.update(live=False, available_at=av, inputs_visible_at=int(V))
        sg = prev[t][0]; sig = sg[:4] + (False,) + sg[5:]
        rows.append(rec); prev[t] = (sig, rec)

M = pd.DataFrame(rows, columns=COLS)
M = M.sort_values(['ticker', 'available_at', 'inputs_visible_at']).drop_duplicates(['ticker', 'available_at'], keep='last')
key = ['ticker', 'available_at']
for col in ('available_at', 'inputs_visible_at'): M[col] = pd.to_datetime(M[col].astype('int64'), utc=True).astype('datetime64[ns, UTC]')
M['direction'] = M.direction.astype('Int8'); M['proxy_n'] = M.proxy_n.astype('Int32'); M['live'] = M.live.astype(bool)
out = os.path.join(a.out_dir, 'levinv_map_pit_v1' + ('' if not a.cut else f'.cut-{a.notion}-{a.cut.replace(":", "")}') + '.parquet')
M = M.sort_values(key).reset_index(drop=True)
M.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('levinv_map_pit_v1 rows', len(M), 'tickers', M.ticker.nunique(), 'live=false rows', int((~M.live).sum()),
      M.rule.value_counts().to_dict(), '| cut', a.cut, '->', out)
