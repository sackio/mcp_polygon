#!/usr/bin/env python3
"""levinv_etfs: central levered / inverse ETF-ETN-ETV list, point in time (writer takeover family 2, Ben #tradedesk 11-15 17:38).
Replaces the hand lists tradedesk/projects/rl/src/levinv_etfs.json (rl desk) and indicators/src/levered_etfs.json (+ its copies).
Method = rl's levinv_etfs.py (Coach 10-23: name regex; the reference data has no leverage field; over-match is cheap, under-match
lets one trade, so the regex errs wide), applied to every dated FULL Massive reference snapshot refdata/ticker_ref_snapshots/<D>.parquet
(types ETF/ETN/ETV, active on D).
Out:
  refdata/levinv_etfs_pit.parquet   date, ticker, name  (one row per date the fund was active and matched)
  refdata/levinv_etfs_latest.json   {"source","asof","n_seen","tickers":{sym:name}} for the newest date: drop-in for both old JSONs
  refdata/levinv_etfs_ever.json     same shape, union over every date (incl. delisted) + builders/levinv_seed_hist.json (frozen
                                    indicators-desk hand list, older delistings; name null): for replays before the first snapshot
Read rule: for a decision on D use the newest date < D in levinv_etfs_pit; before the first date use levinv_etfs_ever.
Usage: levinv_etfs.py"""
import glob, json, os, re
import pandas as pd
D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
PAT = re.compile(r"\b(\d(\.\d+)?x|-\d(\.\d+)?x|ultra(pro|short)?|bear|bull|inverse|short|leveraged|"
                 r"daily (target|2x|3x)|2x|3x|-1x|-2x|-3x)\b", re.I)
NOT_LEV = re.compile(r"short[- ]?(term|duration|maturity|dated)|ultra[- ]?short (bond|income|duration|"
                     r"term|treasury|municipal|muni)", re.I)
MARK = re.compile(r"\b(-?\d(\.\d+)?x|bear|inverse|leveraged|proshares ultra|ultrapro|vix)\b", re.I)
hit = lambda nm: bool(PAT.search(nm)) and not (NOT_LEV.search(nm) and not MARK.search(nm))
rows, seen = [], {}
for f in sorted(glob.glob(D + 'ticker_ref_snapshots/*.parquet')):
    d = os.path.basename(f)[:10]
    s = pd.read_parquet(f, columns=['ticker', 'name', 'type', 'active'])
    s = s[s.active & s.type.isin(['ETF', 'ETN', 'ETV'])]
    seen[d] = len(s)
    m = s[s.name.fillna('').map(hit)]
    rows.append(pd.DataFrame({'date': pd.Timestamp(d), 'ticker': m.ticker.values, 'name': m.name.values}))
o = pd.concat(rows, ignore_index=True).drop_duplicates(['date', 'ticker']).sort_values(['date', 'ticker']).reset_index(drop=True)
o.to_parquet(D + 'levinv_etfs_pit.parquet.part', index=False); os.replace(D + 'levinv_etfs_pit.parquet.part', D + 'levinv_etfs_pit.parquet')
last = o.date.max(); L = o[o.date == last]
for must in ('SOXS', 'SOXL', 'TQQQ', 'SQQQ', 'SPXU', 'UVXY'):
    if must not in set(L.ticker): print('WARN %s not matched on %s' % (must, last.date()))
src = 'massive ticker_ref_snapshots (ETF/ETN/ETV, active), name regex (rl levinv_etfs.py method)'
def dump(path, df, asof, n):
    json.dump({'source': src, 'asof': asof, 'n_seen': n, 'tickers': dict(sorted((t, None if pd.isna(n) else str(n)) for t, n in zip(df.ticker, df.name)))}, open(path + '.part', 'w'), indent=0)
    os.replace(path + '.part', path)
dump(D + 'levinv_etfs_latest.json', L, str(last.date()), seen[str(last.date())])
E = o.sort_values('date').drop_duplicates('ticker', keep='last')
# + frozen historical seed (indicators desk hand list, 11-15): funds delisted before the first snapshot, for older replays
seed = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'levinv_seed_hist.json')))['tickers']
add = [t for t in seed if t not in set(E.ticker)]
E = pd.concat([E[['ticker', 'name']], pd.DataFrame({'ticker': add, 'name': [None] * len(add)}, dtype='object')], ignore_index=True)
dump(D + 'levinv_etfs_ever.json', E, 'union %s..%s' % (o.date.min().date(), last.date()), None)
print('dates', o.date.nunique(), o.date.min().date(), '..', last.date(), '| latest', len(L), 'of', seen[str(last.date())], '| ever', len(E))
