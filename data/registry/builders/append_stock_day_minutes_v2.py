"""Incremental append for refdata/stock_day_minutes_v2.parquet: processes only minute_aggs_v1 days newer than the table's max date (same per-day logic as build_stock_day_minutes_v2.py). Idempotent. Pool of 2, run nice 19."""
import glob,os,pandas as pd
from concurrent.futures import ProcessPoolExecutor
from build_stock_day_minutes_v2_lib import f
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_day_minutes_v2.parquet'
if __name__=='__main__':
    o=pd.read_parquet(P);last=str(o.date.max())[:10]
    fs=[p for p in sorted(glob.glob('/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/*/*/*.parquet')) if p[-18:-8]>last]
    if not fs:print('no new days; max',last);raise SystemExit
    with ProcessPoolExecutor(2) as ex:r=list(ex.map(f,fs))
    n=pd.concat(r)
    for c in n.columns[2:]:n[c]=n[c].astype('int16')
    out=pd.concat([o,n],ignore_index=True).drop_duplicates(['date','ticker'],keep='last')
    out.to_parquet(P+'.part',index=False);os.replace(P+'.part',P);print('added',len(n),'days',len(fs),'max',out.date.max())
