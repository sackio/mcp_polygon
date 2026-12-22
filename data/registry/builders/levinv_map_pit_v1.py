#!/usr/bin/env python3
"""levinv_map_pit_v1: levered / inverse ETP -> signed leverage and the underlying ticker its name states, point in time.
quantum-navigator ASSIGN 12-22 ead177f2 (Ben #quantum-navigator 22:33: a data task; from the fund's own reference, no paid data:
ETF Global levered_amount is 403 not entitled). quantum-data/p1pb. plan:P20

Source: the fund NAME in levinv_etfs_splice_v1 (vendor reference), parsed by rule. Provenance kind derived_asof, the
cs_universe_sector_v1 contract: inputs are versions stores only (levinv_etfs_splice_v1, cik_ticker_monthend_pit_v1); a row is
computed from ONE splice row (its name and class) plus "is this token a ticker", answered only from cik_ticker rows visible at or
before that splice row, so available_at / inputs_visible_at are the splice row's own. --cut t rebuilds exactly the rows visible at t.

Out (latest_per [ticker]): ticker, name, class, multiplier, direction (+1 / -1), leverage (= direction * multiplier),
  underlying_ticker, rule, available_at, inputs_visible_at. A version where any derived value or the name changes.
  rule: explicit_x (an 'Nx' in the name) | ultrapro (3) | ultra (2) | double (2) | triple (3) | plain (1: 'Short S&P500', 'Inverse')
        | not_levinv (long/short, short-duration bond, option income: leverage null) | unparsed (null).
  underlying_ticker: an all-caps token of the name that is a ticker in cik_ticker_monthend_pit_v1 (not the fund's own), else null.
APPEND-ONLY against the stored file, else REFUSED.
Usage: levinv_map_pit_v1.py [--asof DIR] [--cut ISO_T [--notion visible_at|available_at]] [--out-dir DIR]"""
import argparse, os, re, sys, pandas as pd

ap = argparse.ArgumentParser(); ap.add_argument('--asof', default='/mnt/db/quantum/qf-data/asof'); ap.add_argument('--cut')
ap.add_argument('--notion', default='visible_at', choices=['visible_at', 'available_at'])
ap.add_argument('--out-dir', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); a = ap.parse_args()
SENTINEL = 4_000_000_000_000_000_000
COLS = ['ticker', 'name', 'class', 'multiplier', 'direction', 'leverage', 'underlying_ticker', 'rule', 'available_at', 'inputs_visible_at']
# maturity / duration phrases: 'VIX Short-Term Futures' is long VIX, 'Ultrashort Municipal' is a short-duration bond fund
TERM = re.compile(r'\b(short|mid|medium|long)[- ]?(term|duration|maturity|dated)\b', re.I)
# not a levered/inverse fund: long/short equity, short-DURATION income funds ('Ultrashort Tax-Free Municipal'; but ProShares
# 'UltraShort 20+ Year Treasury' IS -2x, so treasury/government/bond do not exempt), option income, hedged strategies
NOT_LEVINV = re.compile(r'long\s*/\s*short|short\s+(?:[\w-]+\s+){0,3}(?:municipal|muni|income|duration|credit|tax-free)|'
                        r'option income|covered call|tail risk|hedged', re.I)
INV = re.compile(r'\b(short|bear|inverse|ultrashort)\b|-\s*\d(?:\.\d+)?\s*x\b', re.I)
STOP = {'ETF', 'ETN', 'ETNS', 'ETV', 'ETFS', 'DB', 'MSCI', 'SPDR', 'USD', 'US', 'UBS', 'ETRACS', 'ESG', 'REIT', 'VIX', 'VSTOXX', 'AXS',
        'REX', 'II', 'III', 'IV', 'LLC', 'INC', 'TR', 'FT', 'PLC', 'LP', 'NYSE', 'FANG', 'BTC', 'ETH', 'IPATH', 'MAX', 'NASDAQ', 'AI',
        'CS', 'RBB', 'JPM', 'GS', 'ETP', 'S', 'P', 'A', 'B', 'X', 'T', 'NY', 'EUR', 'JPY', 'GBP', 'CAD', 'CHF', 'AUD', 'EM', 'EAFE', 'FTSE'}


def ns(s): return pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]').astype('int64')


def load(name, cols):
    v = pd.read_parquet(os.path.join(a.asof, name, 'versions.parquet'), columns=cols + ['available_at', 'visible_at', 'seq'])
    v['visible_at'] = ns(v.visible_at); v['available_at'] = ns(v.available_at)
    v = v[v.visible_at < SENTINEL]
    if a.cut: v = v[(v.visible_at if a.notion == 'visible_at' else v.available_at) <= ns(pd.Series([a.cut])).iloc[0]]
    return v


def parse(name, cls):
    """-> (multiplier, direction, rule) from the name alone."""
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


# ---------- inputs
sp = load('levinv_etfs_splice_v1', ['ticker', 'name', 'class'])
ct = load('cik_ticker_monthend_pit_v1', ['ticker'])
first_vis = ct.groupby('ticker').visible_at.min()   # a token is a ticker at t iff some cik_ticker row naming it is visible by t

rows = []
for r in sp.sort_values(['ticker', 'visible_at', 'seq']).itertuples(index=False):
    k, d, rule = parse(r.name, None if pd.isna(r[2]) else str(r[2]))
    und = None
    if rule != 'not_levinv' and r.name is not None and not pd.isna(r.name) and str(r.name) != str(r.name).upper():   # an all-caps name has no ticker tokens to tell apart
        for tok in re.findall(r'(?<![A-Za-z&.])([A-Z]{1,5})(?![A-Za-z&.])', str(r.name)):
            if tok in STOP or tok == r.ticker: continue
            fv = first_vis.get(tok)
            if fv is not None and fv <= r.visible_at: und = tok; break
    rows.append(dict(ticker=r.ticker, name=r.name, **{'class': r[2]}, multiplier=k, direction=d,
                     leverage=(k * d if k is not None and d is not None else None), underlying_ticker=und, rule=rule,
                     available_at=r.available_at, inputs_visible_at=r.visible_at))
M = pd.DataFrame(rows, columns=COLS)
sig = M[['name', 'class', 'leverage', 'underlying_ticker', 'rule']].astype(object).map(str).agg('|'.join, axis=1)
M = M[sig != sig.groupby(M.ticker).shift()]
M = M.sort_values(['ticker', 'available_at', 'inputs_visible_at']).drop_duplicates(['ticker', 'available_at'], keep='last')

key = ['ticker', 'available_at']
for col in ('available_at', 'inputs_visible_at'): M[col] = pd.to_datetime(M[col].astype('int64'), utc=True).astype('datetime64[ns, UTC]')
M['direction'] = M.direction.astype('Int8')
out = os.path.join(a.out_dir, 'levinv_map_pit_v1' + ('' if not a.cut else f'.cut-{a.notion}-{a.cut.replace(":", "")}') + '.parquet')
if not a.cut and os.path.exists(out):
    old = pd.read_parquet(out)
    mm = old.merge(M, on=key, how='left', suffixes=('_o', ''), indicator=True)
    if (mm._merge != 'both').any(): sys.exit(f'REFUSED {out}: {int((mm._merge != "both").sum())} stored rows not in the new derivation')
    for col in [c for c in old.columns if c not in key]:
        p, q = mm[col + '_o'].astype('object'), mm[col].astype('object'); bad = ~((p == q) | (p.isna() & q.isna()))
        if bad.any(): sys.exit(f'REFUSED {out}: column {col} differs on {int(bad.sum())} stored rows')
    add = M.merge(old[key], on=key, how='left', indicator=True); add = add[add._merge == 'left_only'][COLS]
    M = pd.concat([old, add], ignore_index=True); print('append-only: kept', len(old), 'added', len(add))
M = M.sort_values(key).reset_index(drop=True)
M.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('levinv_map_pit_v1 rows', len(M), 'tickers', M.ticker.nunique(), M.rule.value_counts().to_dict(), '| cut', a.cut)
