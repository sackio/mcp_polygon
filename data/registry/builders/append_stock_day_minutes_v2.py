"""Incremental append for refdata/stock_day_minutes_v2.parquet: processes only minute_aggs_v1 days newer than the table's max date (same per-day logic as build_stock_day_minutes_v2.py). Idempotent. Pool of 2, run nice 19."""
import glob,os,pandas as pd
from concurrent.futures import ProcessPoolExecutor
from build_stock_day_minutes_v2_lib import f
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_day_minutes_v2.parquet'
def _last():
    import pyarrow.parquet as pq
    m=pq.ParquetFile(P).metadata;j=pq.ParquetFile(P).schema_arrow.get_field_index('date')
    st=[m.row_group(g).column(j).statistics for g in range(m.num_row_groups)]
    if all(x is not None and x.has_min_max for x in st):return str(max(x.max for x in st))[:10]
    return str(pq.read_table(P,columns=['date'])['date'].to_pandas().max())[:10]
if __name__=='__main__':
    # 11-17: streaming append. Reading all 49.6M rows into pandas (and forking the pool after it) OOMed a 6Gi pod.
    # New days are all > the table's max date, so old rows are copied batch by batch and the new rows appended; no global dedupe needed.
    import pyarrow as pa,pyarrow.parquet as pq
    last=_last()
    fs=[p for p in sorted(glob.glob('/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/*/*/*.parquet')) if p[-18:-8]>last]
    if not fs:print('no new days; max',last);raise SystemExit
    with ProcessPoolExecutor(2) as ex:r=list(ex.map(f,fs))
    n=pd.concat(r)
    for c in n.columns[2:]:n[c]=n[c].astype('int16')
    n=n.drop_duplicates(['date','ticker'],keep='last')
    src=pq.ParquetFile(P);sch=src.schema_arrow
    nt=pa.Table.from_pandas(n[sch.names],preserve_index=False).cast(sch)
    with pq.ParquetWriter(P+'.part',sch) as w:
        for b in src.iter_batches(batch_size=2_000_000):w.write_table(pa.Table.from_batches([b],schema=sch),row_group_size=2_000_000)
        w.write_table(nt)
    os.replace(P+'.part',P);print('added',len(n),'days',len(fs),'max',n.date.max())
