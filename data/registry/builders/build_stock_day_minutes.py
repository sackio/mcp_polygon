import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pyarrow.parquet as pq,pyarrow as pa,pyarrow.compute as pc,glob,pandas as pd
from concurrent.futures import ProcessPoolExecutor
def f(p):
    t=pq.read_table(p,columns=['ticker']);vc=pc.value_counts(t['ticker']);df=pd.DataFrame({'ticker':vc.field('values').to_pylist(),'d_minutes':vc.field('counts').to_pylist()});df.insert(0,'date',p[-18:-8]);return df
fs=sorted(glob.glob('/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/*/*/*.parquet'))
with ProcessPoolExecutor(3) as ex: r=list(ex.map(f,fs,chunksize=20))
o=pd.concat(r);o['d_minutes']=o.d_minutes.astype('int16')
o.to_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_day_minutes.parquet',index=False);print(len(o))
