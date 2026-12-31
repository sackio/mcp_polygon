#!/usr/bin/env python3
"""levinv_map_pit_v1: levered / inverse ETP -> signed leverage, the underlying ticker its name states, whether it is still listed,
and the instrument its returns track, point in time.
quantum-navigator ASSIGN 12-22 ead177f2 (Ben #quantum-navigator 22:33: a data task; from the fund's own reference, no paid data:
ETF Global levered_amount is 403 not entitled). quantum-data/p1pb. Restated 12-22 for navigator 73b3f9ee (ended funds never
closed; index-named funds had no underlying; 'Ultra QQQ Equal Weight' mapped to QQQ). plan:P20

Inputs are versions stores only (provenance derived_asof): ticker_details_pit_v1 (names), levinv_etfs_splice_v1 (a full membership snapshot per date: monthly to
2026-11, daily after), cik_ticker_monthend_pit_v1, total_returns_daily_v1 (ret_px), dollar_volume_rank_pit_v1 (ETF list). A row is
computed at one splice snapshot S from rows visible by S's visible_at; inputs_visible_at = the newest input row it used.

Out (latest_per [ticker]): ticker, name, class, multiplier, direction (+1 / -1), leverage (= direction * multiplier),
  underlying_ticker, live, proxy_ticker, proxy_beta, proxy_corr, proxy_n, rule, available_at, inputs_visible_at.
  rule: explicit_x | ultrapro (3) | ultra (2; ProShares names only, else not_levinv) | double (2) | triple (3) | plain (1) | not_levinv (leverage null) | unparsed (null).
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
    No token: the name's company (quantum-data f7dd4343): residual() strips issuer/wrapper/leverage words ('T-Rex 2X Long NVIDIA Daily
    Target ETF' -> 'NVIDIA'), matched to a listed issuer in ticker_details_pit_v1 (names visible from 2025-11-28) by company(); with
    returns it must fit at |corr| >= CO_CORR. underlying_basis: name_token | name_company | null.
  reset: how often the fund resets its leverage, as its NAME states it: daily | weekly | monthly | quarterly; null when the name
    does not say (every ProShares 'Ultra' name, most ETNs) and for not_levinv. 'Monthly Pay' / 'Quarterly Pay' name the coupon, not
    the reset, so they give null. No source we hold states it otherwise (ticker_details and levinv_etfs carry names only).
    navigator 84c7a7aa (SPYQ resets quarterly).
  underlying_index: when no underlying_ticker, the residual of the name, i.e. what the fund says it tracks ('Semiconductor', 'Bloomberg
    Natural Gas', 'Dogecoin'); null for not_levinv. An index fund carries it with its proxy_ticker (SOXL: Semiconductor + SOXX).
  A version is written when any derived value or the name changes (proxy_beta/corr/n are measurements and alone never version).
Usage: levinv_map_pit_v1.py [--asof DIR] [--cut ISO_T [--notion visible_at|available_at]] --out-dir DIR"""
import argparse, os, re, sys, time
import numpy as np, pandas as pd, pyarrow.dataset as ds
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _known

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof'); ap.add_argument('--cut')
ap.add_argument('--notion', default='visible_at', choices=['visible_at', 'available_at'])
ap.add_argument('--out-dir', required=True)
ap.add_argument('--prev', help='the published file; default: the file this run replaces')
ap.add_argument('--first', action='store_true', help='no published file yet: every row at its inputs\' time'); a = ap.parse_args()
SENTINEL = 4_000_000_000_000_000_000
LAND_S = 1500   # from this run to the store a live reader asks: capture (up to 10 min), store build, the store pod's 10 min folder cache
FIT_N, MIN_N, MIN_CORR, TIE, TOKEN_SLACK, CO_CORR = 60, 40, 0.90, 0.002, 0.01, 0.98
COLS = ['ticker', 'name', 'class', 'multiplier', 'direction', 'leverage', 'underlying_ticker', 'underlying_basis', 'underlying_index', 'reset', 'live',
        'proxy_ticker', 'proxy_beta', 'proxy_corr', 'proxy_n', 'rule', 'available_at', 'inputs_visible_at']
MIN_MCAP = 1e9   # a company named in a single-stock fund's name: only listed companies this large are candidates
# words of a fund name that are not what it tracks: issuers, wrappers, leverage and direction words (residual() keeps the rest)
FILLER = re.compile(r"\b(proshares|direxion|t-rex|tradr|graniteshares|leverage shares|defiance|corgi|21shares|microsectors|etracs|max|teucrium|"
                    r"uscf|trueshares|yieldmax|volatility shares|tuttle|axs|rex|ishares|invesco|first trust|the|db|daily|target|etfs?|etns?|"
                    r"shares|trust|fund|bull|bear|long|short|inverse|leveraged|ultrapro|ultrashort|ultra|double|triple|threat|2x|3x|1x|"
                    r"-?\d+(?:\.\d+)?x|monthly|pay|series [a-z]|due .*$|index|strategy|inc\.?|,)(?=\s|$|,)", re.I)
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
    v = _known.read(os.path.join(a.asof, name, 'versions.parquet'),   # an input row counts from when we held it
                    cols + ['available_at', 'visible_at', 'seq'], filt)
    v['visible_at'] = ns(v.visible_at); v['available_at'] = ns(v.available_at)
    v = v[v.visible_at < SENTINEL]
    if CUT is not None: v = v[(v.visible_at if a.notion == 'visible_at' else v.available_at) <= CUT]
    return v


RESET = re.compile(r'\b(daily|weekly|monthly|quarterly)\b(?!\s+pay\b)', re.I)


def reset_of(name, rule):
    if rule == 'not_levinv' or name is None or pd.isna(name): return None
    m = RESET.search(str(name)); return m.group(1).lower() if m else None


def parse(name, cls):
    if name is None or pd.isna(name): return None, None, 'unparsed'
    s = str(name)
    if NOT_LEVINV.search(s): return None, None, 'not_levinv'
    core = TERM.sub(' ', s); low = core.lower()
    m = re.search(r'(-?\s*\d+(?:\.\d+)?)\s*x\b', low)
    if m: k, rule = abs(float(m.group(1).replace(' ', ''))), 'explicit_x'
    # 'Ultra' means 2x (UltraPro 3x) only in ProShares names; elsewhere it is a style word, never a multiple: Innovator
    # 'U.S. Equity Ultra Buffer' (buffer funds, proxy_beta 0.45-1.01 on SPY), 'Ultra Short' bond funds (BILZ, SPTU, CVSB),
    # 'Ultra-Small Company', 'Ultra Dividend Revenue', 'Ultra Risk Parity' (navigator 93502c4c).
    elif re.search(r'\bultra', low) and 'proshares' not in low: return None, None, 'not_levinv'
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
        for t in (tok, tok[:-1] + '.' + tok[-1] if len(tok) >= 4 and tok[-1] in 'AB' else None):   # BRKB -> BRK.B
            fv = first_vis.get(t) if t else None
            if fv is not None and fv <= vis: return t
    return None


def residual(name):
    """What the fund name says it tracks, once issuer, wrapper, leverage and direction words are removed: 'Direxion Daily Semiconductor
    Bull 3X ETF' -> 'Semiconductor', 'T-Rex 2X Long NVIDIA Daily Target ETF' -> 'NVIDIA'. None if nothing is left."""
    if name is None or pd.isna(name): return None
    r = re.sub(r'\s+', ' ', FILLER.sub(' ', str(name))).strip(' -/&')
    return r or None


def cnorm(x): return re.sub(r'\s+', ' ', re.sub(r'[^a-z0-9 ]', ' ', str(x).lower().replace('&', ' and '))).strip()


CORP = re.compile(r'\b(inc|incorporated|corp|corporation|co|company|ltd|limited|plc|pbc|sa|nv|ag|se|holdings?|group|class [a-z]|'
                  r'common|capital stock|ordinary|american depositary|adr|ads)\b.*$')
ALIAS = {'spacex': 'space exploration technologies'}   # a brand the fund names that the vendor lists under its legal name


def issuer(n): return CORP.sub('', cnorm(n)).strip()


def company(res, own, V):
    """Listed companies (CS/ADRC, market cap >= MIN_MCAP, newest ticker_details_pit_v1 row visible by V) whose issuer name, with the
    corporate suffix cut (Inc, Corp, Ltd, PBC, Class A, Common Stock, ADS ...), EQUALS the residual ('NVIDIA' -> 'Nvidia Corp' -> NVDA;
    'Gold' is not 'Gold Fields Ltd', 'Space' is not 'Space Exploration Technologies'). Share classes of the one issuer are all returned
    (GOOGL, GOOG); two issuers -> ambiguous -> none."""
    if res is None: return []
    k = cnorm(res); k = ALIAS.get(k, k)
    if len(k) < 3: return []
    c = [t for t in CAND.get(k, ()) if t != own]
    if not c: return []
    cur = td_at(V)
    c = cur[cur.ticker.isin(c) & (cur.market_cap >= MIN_MCAP)]
    if c.empty: return []
    c = c[[issuer(n) == k for n in c.name]]
    if c.empty or len({issuer(n) for n in c.name}) > 1: return []
    return list(c.sort_values('market_cap', ascending=False).ticker)


_TD = {}
def td_at(V):
    if V not in _TD:
        t = td[td.visible_at <= V]
        _TD.clear(); _TD[V] = t.sort_values(['ticker', 'visible_at', 'seq']).drop_duplicates('ticker', keep='last')
    return _TD[V]


if a.cut: CUT = int(ns(pd.Series([a.cut])).iloc[0])
sp = load('levinv_etfs_splice_v1', ['date', 'ticker', 'name', 'class'])
sp = sp[sp.ticker != '__planted__']
for _f in (sp,):
    _f['date'] = pd.to_datetime(_f.date).dt.tz_localize(None) if pd.to_datetime(_f.date).dt.tz is not None else pd.to_datetime(_f.date)
ct = load('cik_ticker_monthend_pit_v1', ['ticker'])
first_vis = ct.groupby('ticker').visible_at.min()
td = load('ticker_details_pit_v1', ['ticker', 'name', 'type', 'market_cap'], ds.field('type').isin(['CS', 'ADRC']))   # names from 2025-11-28
CAND = {}   # residual (normalized) -> tickers whose company name starts with it as whole words
_tn = td.drop_duplicates(['ticker', 'name'])[['ticker', 'name']]
_res = {ALIAS.get(cnorm(r), cnorm(r)) for r in (residual(n) for n in sp.name.dropna().unique()) if r and len(cnorm(r)) >= 3}
for t, n in zip(_tn.ticker, _tn.name):
    k = issuer(n)
    if k in _res: CAND.setdefault(k, set()).add(t)
dv = load('dollar_volume_rank_pit_v1', ['date', 'type', 'rank', 'ticker'], ds.field('type') == 'ETF')
dv['date'] = pd.to_datetime(dv.date).dt.tz_localize(None) if pd.to_datetime(dv.date).dt.tz is not None else pd.to_datetime(dv.date)
dv_vis = dv.groupby('date').visible_at.max().sort_index()
levset = set(sp.ticker)
toks = {t for n in sp.name.dropna().unique() for t in re.findall(r'(?<![A-Za-z&.])([A-Z]{1,5})(?![A-Za-z&.])', str(n))}
want = sorted(levset | set(dv.ticker) | (toks - STOP) | {t[:-1] + '.' + t[-1] for t in toks if len(t) >= 4 and t[-1] in 'AB'}
              | {t for v in CAND.values() for t in v})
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
        toks_now |= {t for r in cur.itertuples(index=False) for t in company(residual(r.name), r.ticker, V)}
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
        basis = 'name_token' if tok else None
        if tok is None and rule != 'not_levinv':
            co = company(residual(r.name), r.ticker, V)
            if co: tok, basis = co[0], 'name_company'
            if len(co) > 1 and fit and r.ticker in fit['F']:   # share classes: the one whose returns fit best
                i0 = fit['F'][r.ticker]; cc = [(abs(fit['corr'][i0, fit['Ci'][x]]), x) for x in co if x in fit['Ci']]
                cc = [z for z in cc if np.isfinite(z[0])]
                if cc: tok = max(cc)[1]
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
                    elif basis == 'name_company' and ac[tj] < CO_CORR: und = None   # a basket named like a company (Quantum Computing)
                    elif ac[tj] >= top - TOKEN_SLACK and fit['C'][j] != tok and basis == 'name_company':
                        px, pc, pb, pn = tok, float(fit['corr'][i, tj]), float(fit['beta'][i, tj]), int(fit['n'][i, tj])
                ivis = max(ivis, fit['vis'])
        if und is None: basis = None
        uidx = residual(r.name) if und is None and rule != 'not_levinv' else None
        rec = dict(ticker=r.ticker, name=r.name, **{'class': r[3]}, multiplier=k, direction=d,
                   leverage=(k * d if k is not None and d is not None else None), underlying_ticker=und, underlying_basis=basis,
                   underlying_index=uidx, reset=reset_of(r.name, rule), live=True,
                   proxy_ticker=px, proxy_beta=pb, proxy_corr=pc, proxy_n=pn, rule=rule,
                   available_at=int(r.available_at), inputs_visible_at=ivis)
        sig = (rec['name'], rec['class'], rec['leverage'], und, True, px, rule, uidx)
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
# A fit over other columns sums in another order: its last digit moves (12-30: 1,089 of 5,265 published rows, by at most 4e-15), and the
# store then holds each row again as a restatement. The published figures of a row stay where every other column is equal and both new ones
# differ by rounding only (quantum-reviewer f8490473). The published file has one row per key, the newest version.
if not a.cut and not a.first:
    if not os.path.exists(a.prev or out): sys.exit(f'REFUSED: no published file {a.prev or out} (--prev, or --first)')
    old = pd.read_parquet(a.prev or out)
    if old.duplicated(key).any(): sys.exit(f'REFUSED: {a.prev or out} has a key twice')
    # A row is read from when it lands, not from its inputs' time: the daily run is two hours after them, across the open (quantum-reviewer
    # ed43bdad). A row of a snapshot newer than the published file gets available_at = this run + LAND_S (a nanosecond apart per snapshot);
    # inputs_visible_at keeps its inputs' time, and by (ticker, inputs_visible_at) a later run finds it again. A row the published file
    # lacks at an OLDER time is a revision of history: it keeps its inputs' time, and the store refuses it until someone looks.
    kt = ['ticker', 'inputs_visible_at']; land = old[~old.set_index(key).index.isin(M.set_index(key).index)]
    if land.duplicated(kt).any(): sys.exit(f'REFUSED: {a.prev or out}: two landed rows of one input time')
    at = M[kt].merge(land[kt + ['available_at']], on=kt, how='left', validate='many_to_one').available_at
    if at.notna().sum() != len(land): sys.exit(f'REFUSED: {len(land) - at.notna().sum()} published rows are not in this rebuild: {land.ticker.head(5).tolist()}')
    new = (M.inputs_visible_at > old.inputs_visible_at.max()).to_numpy()
    step = pd.to_timedelta(M.inputs_visible_at.where(new).rank(method='dense').fillna(0).astype('int64') - 1, unit='ns')
    M['available_at'] = at.where(at.notna(), M.available_at.where(~new, pd.Timestamp(time.time_ns() + LAND_S * 10**9, tz='UTC') + step)).astype('datetime64[ns, UTC]')
    if M.duplicated(key).any(): sys.exit('REFUSED: a key twice after landing')
    M = M.sort_values(key).reset_index(drop=True)
    print('rows landing now', int(new.sum()), 'landed before', len(land))
    o = M[key].merge(old, on=key, how='left', validate='one_to_one', indicator=True)
    fitc = ['proxy_beta', 'proxy_corr']; near = np.array(o._merge == 'both'); moved = np.zeros(len(M), bool)
    for col in M.columns:
        x, y = M[col], o[col]; none = x.isna().to_numpy() & y.isna().to_numpy()
        if col in fitc:
            d = np.abs(x.to_numpy(float, na_value=np.nan) - y.to_numpy(float, na_value=np.nan)); near &= none | (d <= 1e-12); moved |= d > 0
        else: near &= none | np.array([u is not pd.NA and v is not pd.NA and u == v for u, v in zip(x.astype(object), y.astype(object))])
    for col in fitc: M[col] = np.where(near, o[col].to_numpy(float, na_value=np.nan), M[col].to_numpy(float, na_value=np.nan))
    print('rows kept as published against rounding', int((near & moved).sum()), 'of', len(old), 'from', a.prev or out)
M.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('levinv_map_pit_v1 rows', len(M), 'tickers', M.ticker.nunique(), 'live=false rows', int((~M.live).sum()),
      M.rule.value_counts().to_dict(), '| cut', a.cut, '->', out)
