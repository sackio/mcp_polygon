#!/usr/bin/env python3
"""Japan MOF JGB benchmark yields via apis japan-government-bond-yields -> refdata/jgb_yields_vintages.parquet (1Y..40Y, daily, 1974+; cols date,y1y..y40y,available_at,h,captured_at,backfill).
available_at = next row's date 00:30 UTC (09:30 JST): MOF posts date D in jgbcme.csv the next JP business morning (file mtime 00:30:34Z per apis 2026-10-23); newest row (no successor yet) = capture time. Revisions append a new row. Usage: jgb_yields.py [backfill|daily]"""
import sys,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/jgb_yields_vintages.parquet'
def get(a,b):
    r=u.call('japan-government-bond-yields',{'dateFrom':a,'dateTo':b,'maxItems':500},tries=3)
    if r is None:return None,True
    return r['items'],r['truncated']
def stamp(df):
    d=pd.to_datetime(df['date'],utc=True);nx=pd.Series(sorted(d.unique()));nx=dict(zip(nx,nx.shift(-1)))
    df['available_at']=d.map(nx)+pd.Timedelta(minutes=30);df['available_at']=df['available_at'].fillna(pd.Timestamp.now(tz='UTC'));return df
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
if mode=='backfill':
    n=fail=0
    for y in range(1974,pd.Timestamp.now().year+1):
        it,tr=get(f'{y}-01-01',f'{y}-12-31')
        if it is None or tr:
            fail+=1;print('retry halves',y,tr,flush=True);it=[]
            for a,b in((f'{y}-01-01',f'{y}-06-30'),(f'{y}-07-01',f'{y}-12-31')):
                i2,t2=get(a,b);it+=i2 or []
        if it:n=u.merge(P,stamp(pd.DataFrame(it)),True)
    print('rows',n,'retries',fail)
else:
    it,_=get((pd.Timestamp.now()-pd.Timedelta(days=45)).strftime('%Y-%m-%d'),pd.Timestamp.now().strftime('%Y-%m-%d'))
    print('rows',u.merge(P,stamp(pd.DataFrame(it)),False) if it else 'fail')
