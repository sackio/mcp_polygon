#!/usr/bin/env python3
"""One-time: give vbt_panel_bars_v1's versions.parquet the new column `against` (null on the rows held so far, all of them test rows), in the layout store_put writes for the new entry. Every other value, and frontier.json, stay as they are. usage: add_column.py <store folder>   plan:P20"""
import os, sys, pyarrow as pa, pyarrow.parquet as pq
d = sys.argv[1]; p = f'{d}/versions.parquet'; t = pq.ParquetFile(p).read()
if 'against' in t.column_names: sys.exit('column is already there: nothing done')
assert set(t.column('panel').to_pylist()) <= {'__planted__', '__massive_test__'}, 'a real row is held: stop'
n = t.add_column(t.column_names.index('trade') + 1, 'against', pa.nulls(t.num_rows, pa.list_(pa.string())))
pq.write_table(n, p + '.tmp', compression='zstd')
assert pq.ParquetFile(p + '.tmp').read().drop_columns(['against']).equals(t)
os.replace(p + '.tmp', p); print('rows', t.num_rows, 'columns', len(t.column_names), '->', len(n.column_names))
