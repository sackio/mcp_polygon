#!/usr/bin/env python3
"""levinv_etfs: central levered / inverse ETF-ETN-ETV list, point in time (writer takeover family 2, Ben #tradedesk 11-15 17:38).
Replaces the hand lists tradedesk/projects/rl/src/levinv_etfs.json (rl desk) and indicators/src/levered_etfs.json (+ its copies).
Method = rl's levinv_etfs.py (Coach 10-23: name regex; the reference data has no leverage field; over-match is cheap, under-match
lets one trade, so the regex errs wide), applied to every dated FULL Massive reference snapshot refdata/ticker_ref_snapshots/<D>.parquet
(types ETF/ETN/ETV, active on D; + ETS from 2026-11-28, ETS_FROM below).
Out:
  refdata/levinv_etfs_pit.parquet   date, ticker, name, type, class (lev|inv|vol; null = name unknown), is_etf (ETN false), source
                                    (snapshot; dated reference snapshots, 2025-11-28+). Monthly 2004-01..2025-10 history is a
                                    SEPARATE opt-in file, refdata/levinv_etfs_hist.parquet (levinv_etfs_hist.py), same columns
  refdata/levinv_etfs_latest.json   {"source","asof","n_seen","tickers":{sym:name}} for the newest date: drop-in for both old JSONs
  refdata/levinv_etfs_ever.json     same shape, union over every date (incl. delisted) + builders/levinv_seed_hist.json (frozen
                                    indicators-desk hand list, older delistings; name null): for replays before the first snapshot
Read rule: for a decision on D use the newest date < D in levinv_etfs_pit; before the first date use levinv_etfs_ever.
Usage: levinv_etfs.py"""
import glob, json, os, re
import pandas as pd
D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
import sys; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from levinv_class import hit, klass   # shared with levinv_etfs_hist.py
ETS_FROM = '2026-11-28'   # type ETS (single-stock funds, e.g. ADBU, CRSH) counted from this snapshot date on; earlier rows unchanged
                          # (quantum-reviewer 11-28 approved; levinv_etfs_pit is immutable, so no restatement of signed rows)
rows, seen = [], {}
for f in sorted(glob.glob(D + 'ticker_ref_snapshots/*.parquet')):
    d = os.path.basename(f)[:10]
    s = pd.read_parquet(f, columns=['ticker', 'name', 'type', 'active'])
    s = s[s.active & s.type.isin(['ETF', 'ETN', 'ETV'] + (['ETS'] if d >= ETS_FROM else []))]
    seen[d] = len(s)
    m = s[s.name.fillna('').map(hit)]
    rows.append(pd.DataFrame({'date': pd.Timestamp(d), 'ticker': m.ticker.values, 'name': m.name.values, 'type': m.type.values}))
o = pd.concat(rows, ignore_index=True).drop_duplicates(['date', 'ticker'])
o['date'] = o.date.astype('datetime64[ms]')
o['class'] = o.name.map(klass); o['is_etf'] = o.type.map({'ETF': True, 'ETV': True, 'ETS': True, 'ETN': False}).astype('boolean'); o['source'] = 'snapshot'
# levinv_etfs_hist.parquet (monthly 2004-01..2025-10) is NOT prepended: readers of this file before 2025-11-28 fall back to the
# ever superset, and a frozen backtest must keep that (quantum-navigator 11-24). Read the history file explicitly, opt in.
for c in ('ticker', 'name', 'type', 'class', 'source'): o[c] = o[c].astype('string')
o = o.sort_values(['date', 'ticker']).reset_index(drop=True)
o.to_parquet(D + 'levinv_etfs_pit.parquet.part', index=False); os.replace(D + 'levinv_etfs_pit.parquet.part', D + 'levinv_etfs_pit.parquet')
last = o.date.max(); L = o[o.date == last]; S = o[o.source == 'snapshot']
for must in ('SOXS', 'SOXL', 'TQQQ', 'SQQQ', 'SPXU', 'UVXY'):
    if must not in set(L.ticker): print('WARN %s not matched on %s' % (must, last.date()))
src = 'massive ticker_ref_snapshots (ETF/ETN/ETV, + ETS from %s, active), name regex (rl levinv_etfs.py method)' % ETS_FROM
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
print('dates', o.date.nunique(), '(snapshot', S.date.nunique(), ')', o.date.min().date(), '..', last.date(), '| latest', len(L), 'of', seen[str(last.date())], '| ever', len(E))
