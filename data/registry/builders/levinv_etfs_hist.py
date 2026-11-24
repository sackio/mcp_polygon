#!/usr/bin/env python3
"""levinv_etfs_hist: monthly back-history 2004-01..2025-10 for levinv_etfs_pit (thread-quantum-lab-5 ask, 11-24).
Massive's dated reference list is far too sparse before ~2010 to snapshot (date=2009-06-30 type=ETF returns 24 rows; SSO/QLD/SDS
absent; measured 11-24), so the history is built the other way round:
  universe = today's reference ETF/ETN/ETV, active AND delisted (name, type, delisted_utc), name-regex matched exactly as
             levinv_etfs.py, + builders/levinv_seed_hist.json tickers not in it (type unknown, name from the per-ticker
             reference call when it answers)
  presence = the ticker traded (stock_day_aggs_unadj) in the last 5 sessions of the month, for delisted names on or before
             delisted_utc + 5 days, and only in the symbol's last unbroken run of months (gap > 6 months = reused ticker)
Out: refdata/levinv_etfs_hist.parquet  date (last session of month), ticker, name, type, class, is_etf, source='regex_tradespan'
⚠️ Tickers are reused and renames are not stitched (stock_day_aggs_unadj traps): a symbol that belonged to a different product
before today's fund can appear earlier. Over-match is the accepted error direction (levinv_etfs.py). Products delisted and never
in Massive's reference or the seed list are missed.
OPT-IN: levinv_etfs_pit does NOT include these rows (existing readers keep the ever-superset fallback before 2025-11-28). Usage: levinv_etfs_hist.py   (run from the repo root; one-off, ~5 min)"""
import json, os, re, sys, time, urllib.request
import pandas as pd, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
R = '/mnt/nas/data/code/forks/mcp_polygon/'; D = R + 'data/refdata/'
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from levinv_class import hit, klass
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
END = '2025-11-01'

def get(u):
    for i in range(5):
        try: return json.load(urllib.request.urlopen(u, timeout=60))
        except urllib.error.HTTPError as e:
            if e.code == 404: return {}
            if i == 4: raise
        except Exception:
            if i == 4: raise
        time.sleep(5 * (i + 1))

rows = []
for t in ('ETF', 'ETN', 'ETV'):
    for act in ('true', 'false'):
        u = f'https://api.massive.com/v3/reference/tickers?market=stocks&type={t}&active={act}&limit=1000&apiKey={K}'
        while u:
            o = get(u); rows += o.get('results') or []
            u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
U = pd.DataFrame(rows)[['ticker', 'name', 'type', 'active', 'delisted_utc']]
U = U.sort_values('active', ascending=False).drop_duplicates('ticker')   # an active row wins over an old delisted one
U = U[U.name.fillna('').map(hit)]
seed = json.load(open(os.path.dirname(os.path.abspath(__file__)) + '/levinv_seed_hist.json'))['tickers']
extra = []
for s in sorted(set(seed) - set(U.ticker)):
    r = (get(f'https://api.massive.com/v3/reference/tickers/{s}?apiKey={K}') or {}).get('results') or {}
    extra.append({'ticker': s, 'name': r.get('name'), 'type': r.get('type'), 'active': r.get('active'), 'delisted_utc': r.get('delisted_utc')})
U = pd.concat([U, pd.DataFrame(extra)], ignore_index=True)
print('universe', len(U), '(seed-only', len(extra), ')', U.type.value_counts(dropna=False).to_dict(), flush=True)

f = pq.ParquetFile(D + 'stock_day_aggs_unadj.parquet'); tk = pa.array(U.ticker.tolist()); parts = []
for g in range(f.num_row_groups):
    t = f.read_row_group(g, columns=['date', 'ticker'])
    t = t.filter(pc.and_(pc.is_in(t['ticker'], value_set=tk), pc.less(t['date'], END)))
    if t.num_rows: parts.append(t.to_pandas())
A = pd.concat(parts, ignore_index=True).drop_duplicates()
sess = pd.Series(sorted(pq.read_table(D + 'stock_day_aggs_unadj.parquet', columns=['date'],
                                      filters=[('ticker', '=', 'SPY'), ('date', '>=', '2004-01-01'), ('date', '<', END)]).column(0).to_pylist()))
mon = sess.str[:7]; win = sess.groupby(mon).apply(lambda s: s.iloc[-5:].tolist())   # month -> its last 5 sessions
s2m = {d: (m, ds[-1]) for m, ds in win.items() for d in ds}
A = A[A.date.isin(s2m)]
A['date_m'] = A.date.map(lambda d: s2m[d][1])
A = A.merge(U, on='ticker', how='left')
dl = pd.to_datetime(A.delisted_utc, utc=True, errors='coerce').dt.tz_localize(None) + pd.Timedelta(days=5)
A = A[dl.isna() | (pd.to_datetime(A.date) <= dl)]
o = A.drop_duplicates(['date_m', 'ticker'])[['date_m', 'ticker', 'name', 'type']].rename(columns={'date_m': 'date'})
o['date'] = pd.to_datetime(o.date).astype('datetime64[ms]')
# ticker reuse: keep only each symbol's LAST unbroken run of months (a gap > 6 months = an earlier, different product; SDS gap 336 days, VXX old->new ETN 93 days kept; SDS traded
# 2004-2005 under another issuer, the ProShares fund lists 2006-07)
o = o.sort_values(['ticker', 'date']); mi = o.date.dt.year * 12 + o.date.dt.month
brk = (mi.groupby(o.ticker).diff() > 6).astype(int).groupby(o.ticker).cumsum()
o = o[brk == brk.groupby(o.ticker).transform('max')]
o['class'] = o.name.map(klass)
o['is_etf'] = o.type.map({'ETF': True, 'ETV': True, 'ETN': False}).astype('boolean')
o['source'] = 'regex_tradespan'
o = o.sort_values(['date', 'ticker']).reset_index(drop=True)
for c in ('ticker', 'name', 'type', 'class', 'source'): o[c] = o[c].astype('string')
o.to_parquet(D + 'levinv_etfs_hist.parquet.part', index=False); os.replace(D + 'levinv_etfs_hist.parquet.part', D + 'levinv_etfs_hist.parquet')
print('rows', len(o), 'months', o.date.nunique(), o.date.min().date(), '..', o.date.max().date(), 'tickers', o.ticker.nunique(),
      o['class'].value_counts(dropna=False).to_dict())
for chk in ('SSO', 'SDS', 'QLD', 'FAS', 'FAZ', 'VXX', 'XIV', 'TVIX', 'UVXY', 'SVXY', 'TQQQ'):
    s = o[o.ticker == chk]; print(chk, (s.date.min().date(), s.date.max().date(), s['class'].iloc[0]) if len(s) else 'MISSING')
