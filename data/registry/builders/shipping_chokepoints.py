#!/usr/bin/env python3
"""IMF PortWatch chokepoint transits via apis shipping-chokepoints-ports (mode=chokepoints) -> refdata/shipping_chokepoints_vintages.parquet (daily, per chokepoint, vessel counts + capacity by type).
available_at: INFERRED = captured_at for backfill/new rows (PortWatch publishes with ~weekly lag; the `date` is the transit day, NOT when known). Revisions append new rows. API hard-caps 100 rows/call newest-first, so backfill pages 80-day windows per chokepoint from 2019-01-01. Usage: shipping_chokepoints.py [backfill|daily]"""
import sys,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/shipping_chokepoints_vintages.parquet'
def pull(names,a,b):
    out=[]
    for n in names:
        t=pd.Timestamp(a)
        while t<=pd.Timestamp(b):
            e=min(t+pd.Timedelta(days=79),pd.Timestamp(b))
            r=u.call('shipping-chokepoints-ports',{'mode':'chokepoints','names':n,'dateFrom':t.strftime('%Y-%m-%d'),'dateTo':e.strftime('%Y-%m-%d'),'maxItems':500},tries=3)
            if r is None:print('fail',n,t.date(),flush=True)
            else:
                if len(r['items'])>=100:print('CAP',n,t.date(),flush=True)
                out+=r['items']
            t=e+pd.Timedelta(days=1)
    return out
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
r=u.call('shipping-chokepoints-ports',{'mode':'chokepoints','maxItems':500},tries=3)
names=sorted({i['portname'] for i in (r or {'items':[]})['items']}) if r else []
if not names:print('fail no names');sys.exit()
now=pd.Timestamp.now()
it=pull(names,'2019-01-01' if mode=='backfill' else (now-pd.Timedelta(days=45)).strftime('%Y-%m-%d'),now.strftime('%Y-%m-%d'))
df=pd.DataFrame(it).drop_duplicates()
df['available_at']=pd.Timestamp.now(tz='UTC').floor('s')
print('names',len(names),'rows',len(df),'total',u.merge(P,df,mode=='backfill'))
