#!/usr/bin/env python3
"""options_day_top500: OPRA day_aggs parsed, restricted to underlyings that were EVER in the PIT top-500 by trailing-60d median
dollar volume (stock_day_aggs_unadj, ranked on data through D-1). Row filter is a superset (any day), not a per-day membership flag.
Output refdata/options_day_top500/YYYY.parquet: date, root, adj, expiry, cp, strike, o,h,l,c,v,n. root has trailing digit stripped; adj=True when the OPRA root had one (adjusted contract after corp action).
Usage: options_day_top500.py [YYYY ...]  (default all years 2014..now; re-run current year to extend)"""
import os,re,sys,glob,numpy as np,pandas as pd,pyarrow.parquet as pq
from multiprocessing import Pool
R='/mnt/store/zpolygon/us_options_opra/day_aggs_v1';D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';O=D+'options_day_top500/';os.makedirs(O,exist_ok=True)
def universe():
    p=O+'_universe.parquet'
    s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v']).to_pandas()
    s=s[s.date>='2014-01-01'];s['dv']=s.c*s.v
    w=s.pivot_table(index='date',columns='ticker',values='dv').sort_index()
    m=w.rolling(60,min_periods=40).median().shift(1)
    rk=m.rank(axis=1,ascending=False)
    ever=sorted(rk.columns[(rk<=500).any()])
    pd.DataFrame({'ticker':ever}).to_parquet(p,index=False);return set(ever)
RX=re.compile(r'^O:([A-Z]+)(\d?)(\d{6})([CP])(\d{8})$')
U=None
def day(f):
    d=pd.read_parquet(f)
    x=d.ticker.str.extract(r'^O:([A-Z]+)(\d?)(\d{6})([CP])(\d{8})$')
    ok=x[0].notna()&x[0].isin(U)
    d=d[ok];x=x[ok]
    out=pd.DataFrame({'date':pd.Timestamp(os.path.basename(f)[:10]),'root':x[0].values,'adj':(x[1]!='').values,
      'expiry':pd.to_datetime(x[2],format='%y%m%d').values,'cp':x[3].values,'strike':x[4].astype('int64').values/1000.0,
      'o':d.open.values,'h':d.high.values,'l':d.low.values,'c':d.close.values,'v':d.volume.values,'n':d.transactions.values})
    return out
if __name__=='__main__':
    U=universe();print('universe',len(U),flush=True)
    yrs=sys.argv[1:] or [str(y) for y in range(2014,pd.Timestamp.now().year+1)]
    nw=int(os.environ.get('OT_WORKERS',0)) or min(8,len(os.sched_getaffinity(0)))   # was Pool(32): 32 day-parsers OOM'd an 18Gi/4-cpu pod (k8s 11-07)
    with Pool(nw) as pool:
        for y in yrs:
            fs=sorted(glob.glob(f'{R}/{y}/*/*.parquet'))
            if y=='2014':fs=[f for f in fs if os.path.basename(f)>='2014-06-02']
            parts=pool.map(day,fs,chunksize=4)
            if not parts:continue
            o=pd.concat(parts,ignore_index=True);o.to_parquet(O+y+'.parquet.part',index=False);os.replace(O+y+'.parquet.part',O+y+'.parquet')
            print(y,len(fs),'days',len(o),'rows',o.date.max().date(),flush=True)
