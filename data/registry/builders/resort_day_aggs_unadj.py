"""Re-cluster refdata/stock_day_aggs_unadj.parquet by (ticker, date), 1M-row row groups, so `ticker in (...)` reads skip row groups
(thread-tradedesk-105, 11-02: a date-ordered file made every group span A..Z; a crowd job went 387 MB -> 2.0 GB peak).
refdata_refresh (MCP container, 06:30/17:10 ET) appends each new session as one small trailing group, which keeps the bulk clustered;
this re-sort folds those back in. Same rows, same schema. Run weekly off-hours (server5 cron, Sat)."""
import os, sys, pyarrow.parquet as pq, pyarrow.compute as pc
P = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_day_aggs_unadj.parquet'
m0 = os.path.getmtime(P); t = pq.read_table(P); n = t.num_rows
t = t.take(pc.sort_indices(t, sort_keys=[('ticker', 'ascending'), ('date', 'ascending')]))
pq.write_table(t, P + '.resort', compression='zstd', row_group_size=1_000_000)
m = pq.ParquetFile(P + '.resort').metadata
assert m.num_rows == n, (m.num_rows, n)
if os.path.getmtime(P) != m0:  # a refresh appended mid-sort: discard rather than drop its rows
    os.remove(P + '.resort'); sys.exit('source changed during sort; rerun')
os.chmod(P + '.resort', 0o644); os.replace(P + '.resort', P)
print('resorted', n, 'row_groups', m.num_row_groups)
