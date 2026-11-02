import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pyarrow.parquet as pq,glob,pandas as pd,numpy as np
from concurrent.futures import ProcessPoolExecutor
def f(p):
    t=pq.read_table(p,columns=['ticker','window_start']).to_pandas()
    w=pd.to_datetime(t.window_start,unit='ns',utc=True).dt.tz_convert('America/New_York')
    m=(w.dt.hour*60+w.dt.minute).values
    t['rth']=((m>=570)&(m<960)).astype('int16');t['pre']=(m<570).astype('int16');t['post']=(m>=960).astype('int16')
    g=t.groupby('ticker',sort=False).agg(d_minutes=('ticker','size'),d_minutes_rth=('rth','sum'),d_minutes_pre=('pre','sum'),d_minutes_post=('post','sum')).reset_index()
    g.insert(0,'date',p[-18:-8]);return g
fs=sorted(glob.glob('/mnt/store/zpolygon/us_stocks_sip/minute_aggs_v1/*/*/*.parquet'))
with ProcessPoolExecutor(3) as ex: r=list(ex.map(f,fs,chunksize=20))
o=pd.concat(r)
for c in o.columns[2:]: o[c]=o[c].astype('int16')
o.to_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_day_minutes_v2.parquet',index=False);print(len(o),o.d_minutes_rth.max())
