"""stock_day_aggs_adj: split-adjusted day bars from stock_day_aggs_unadj + splits (+ AV-confirmed inferred splits).
Memory-bounded (quantum-navigator 11-29 907131c7, Ben 11-28 no per-node exceptions): the split factors are a small per-ticker interval
table built here in Python, and the 50M-row join, sort and write run in DuckDB under DUCKDB_MEM (default 4GB) with spill to DUCKDB_TMP.
Same output as the pandas version it replaces: same columns, dtypes, row order (ticker, date) and bit-identical factors (each interval's
factor is the same left-to-right product of 1/ratio over the splits after that date, in execution_date order).
Env: ADJ_OUT (default refdata/stock_day_aggs_adj.parquet), DUCKDB_MEM, DUCKDB_THREADS, DUCKDB_TMP."""
import os, numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq, duckdb
D = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
U = D + 'stock_day_aggs_unadj.parquet'
OUT = os.environ.get('ADJ_OUT') or D + 'stock_day_aggs_adj.parquet'
s = pq.read_table(D + 'splits.parquet').to_pandas()
s['ratio'] = s.split_to.astype(float) / s.split_from.astype(float); s = s[s.ratio > 0]
s['execution_date'] = s.execution_date.astype(str)
# splits.parquet is not unique on (ticker, execution_date): exact dups -> keep one; groups with conflicting ratios -> excluded (ambiguous); |ratio-1|<3% treated as non-split (ADR/stock-dividend noise)
s['ratio'] = s.ratio.round(8)
s = s.drop_duplicates(['ticker', 'execution_date', 'ratio'])
nr = s.groupby(['ticker', 'execution_date']).ratio.transform('nunique')
s = s[(nr == 1) & ((s.ratio - 1).abs() >= 0.03)]
# + reverse splits Polygon never recorded, confirmed against Alpha Vantage (splits_inferred.py; thread-tradedesk-109 2026-11-01)
inf_f = D + 'splits_inferred.parquet'; fi = pd.Series(dtype=object)
if os.path.exists(inf_f):
    x = pq.read_table(inf_f).to_pandas(); x = x[x.confirmed]
    x = x.assign(ratio=(x.split_to / x.split_from).round(8), execution_date=x.jump_date.astype(str))   # applied at the TAPE jump; AV supplies only the ratio
    x = x[~x.set_index(['ticker', 'execution_date']).index.isin(s.set_index(['ticker', 'execution_date']).index)]
    s = pd.concat([s, x[['ticker', 'execution_date', 'ratio']]], ignore_index=True)
    fi = x.groupby('ticker').execution_date.max()
dmax = pq.read_table(U, columns=['date']).column('date').to_pandas().astype(str).max()
s = s[s.execution_date <= dmax]   # 11-16 desk 116: a split not yet executed (RCT 100:1 on 11-17) must not adjust bars already printed
# interval table: for ticker t with splits e1<=e2<=..ek, a bar dated dt gets f = prod over i (in order) of (1/r_i if dt<e_i else 1.0).
# Between consecutive distinct dates the set {i: dt<e_i} is constant, so one row per interval [lo, hi) carries that exact product.
rows = []
for t, g in s.groupby('ticker'):
    g = g.sort_values('execution_date', kind='stable'); ed = g.execution_date.tolist(); r = g.ratio.tolist()
    cuts = [''] + sorted(set(ed))   # '' sorts before every date string
    for j, lo in enumerate(cuts):
        hi = cuts[j + 1] if j + 1 < len(cuts) else '\U0010ffff'
        f = np.ones(1)
        for e, q in zip(ed, r):
            f = f * np.where(lo < e, 1.0 / q, 1.0)   # any dt in [lo, hi) has dt<e iff lo<e (cuts are the e values)
        rows.append((t, lo, hi, float(f[0])))
iv = pa.table({'ticker': [x[0] for x in rows], 'lo': [x[1] for x in rows], 'hi': [x[2] for x in rows], 'f': [x[3] for x in rows]})
fit = pa.table({'ticker': fi.index.astype(str).tolist(), 'fi': fi.astype(str).tolist()})
del s, rows
tmp = os.environ.get('DUCKDB_TMP', '/tmp/duck'); os.makedirs(tmp, exist_ok=True)
con = duckdb.connect(config={'memory_limit': os.environ.get('DUCKDB_MEM', '4GB'), 'threads': int(os.environ.get('DUCKDB_THREADS', '2')),
                             'temp_directory': tmp, 'max_temp_directory_size': os.environ.get('DUCKDB_TMP_MAX', '9GB'), 'preserve_insertion_order': True})
con.register('iv', iv); con.register('fit', fit)
cols = [f.name for f in pq.read_schema(U)]
sel = ', '.join(f'u."{c}"' for c in cols if c != 'date')
con.execute(f"""COPY (
  SELECT CAST(u.date AS VARCHAR) AS date, {sel}, coalesce(iv.f, 1.0) AS split_factor,
         coalesce(fit.fi > CAST(u.date AS VARCHAR), false) AS split_inferred,
         u.o * coalesce(iv.f, 1.0) AS o_adj, u.h * coalesce(iv.f, 1.0) AS h_adj, u.l * coalesce(iv.f, 1.0) AS l_adj,
         u.c * coalesce(iv.f, 1.0) AS c_adj, u.v / coalesce(iv.f, 1.0) AS v_adj
  FROM read_parquet('{U}') u
  LEFT JOIN iv ON iv.ticker = u.ticker AND CAST(u.date AS VARCHAR) >= iv.lo AND CAST(u.date AS VARCHAR) < iv.hi
  LEFT JOIN fit ON fit.ticker = u.ticker
  ORDER BY u.ticker COLLATE "binary", date COLLATE "binary"
) TO '{OUT}.part' (FORMAT PARQUET, ROW_GROUP_SIZE 1000000)""")
os.replace(OUT + '.part', OUT)
n, nf = con.execute(f"SELECT count(*), avg(CASE WHEN split_factor<>1 THEN 1.0 ELSE 0.0 END) FROM read_parquet('{OUT}')").fetchone()
print(n, nf, flush=True)
