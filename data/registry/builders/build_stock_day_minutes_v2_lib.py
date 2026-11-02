"""per-day worker shared by build_ and append_stock_day_minutes_v2"""
import pyarrow.parquet as pq,pandas as pd
def f(p):
    t=pq.read_table(p,columns=['ticker','window_start']).to_pandas()
    w=pd.to_datetime(t.window_start,unit='ns',utc=True).dt.tz_convert('America/New_York')
    m=(w.dt.hour*60+w.dt.minute).values
    t['rth']=((m>=570)&(m<960)).astype('int16');t['pre']=(m<570).astype('int16');t['post']=(m>=960).astype('int16')
    g=t.groupby('ticker',sort=False).agg(d_minutes=('ticker','size'),d_minutes_rth=('rth','sum'),d_minutes_pre=('pre','sum'),d_minutes_post=('post','sum')).reset_index()
    g.insert(0,'date',p[-18:-8]);return g
