#!/usr/bin/env python3
"""stage-stmx: the live file plus primary_exchange, every other column untouched (Arrow append). plan:P20"""
import sys, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
L, O = '/mnt/server6_nvme_c/massive-refdata/', 'gens/stage-stmx/out/security_type_monthend_pit_v1.parquet'
s = open('gens/stage-stmx/security_type_monthend_pit.py').read(); ns = {'pd': pd, 'SNAP': L + 'ticker_snapshots_monthend.parquet', 'SUPP': L + 'ticker_snapshots_monthend_supp.parquet'}
exec(s[s.index('def exchange('):s.index('d = load_snaps()')], ns)
t = pq.read_table(L + 'security_type_monthend_pit_v1.parquet'); k = t.select(['snap', 'ticker', 'available_basis']).to_pandas(); k['snap'] = pd.to_datetime(k.snap)
b = k.available_basis; src = k.snap.copy(); f = b == 'filled_earlier_snap'
own = k[~b.isin(['filled_earlier_snap', 'bar_no_snap'])][['snap', 'ticker']].assign(src=lambda x: x.snap).sort_values('snap')   # nearest earlier vendor row
y = pd.merge_asof(k[f][['snap', 'ticker']].reset_index().sort_values('snap'), own, on='snap', by='ticker', allow_exact_matches=False); assert y.src.notna().all()
src.loc[y['index'].values] = y.src.values
v = pd.Series(ns['exchange'](src, k.ticker), index=k.index, dtype=object); v[b == 'bar_no_snap'] = None
o = t.append_column('primary_exchange', pa.array([None if x is None or x != x else x for x in v], pa.string())); pq.write_table(o, O, compression='zstd' if False else pq.ParquetFile(L + 'security_type_monthend_pit_v1.parquet').metadata.row_group(0).column(0).compression.lower())
r = pq.read_table(O); assert r.drop(['primary_exchange']).equals(t); print(len(k), 'rows; other columns equal; exchange set', int(v.notna().sum()), v.value_counts().head(8).to_dict()); print('by basis', v.notna().groupby(b).agg(['size', 'sum']).to_dict('index'))
