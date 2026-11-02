#!/usr/bin/env python3
"""cleveland_nowcast: Cleveland Fed inflation nowcast, every daily value per reference month, CPI/core CPI/PCE/core PCE m/m %.
Source: clevelandfed.org nowcast_month.json (reference months 2013-07+; CPI series populated from ~2013-2014). Cols: ref_month, asof_date (the day of the
nowcast), series, value (m/m %), available_at (UTC; INFERRED = asof_date 23:59 ET, daily update time not published), captured_at (first time this
builder saw the row). Actual realized m/m per ref_month (as published by the Fed's file) is in cleveland_nowcast_actuals.
APPEND-ONLY on (ref_month, asof_date, series): the vendor file is a rolling window, so old vintages are kept from first capture.
The history inside the file is the vendor's archive; whether early days were re-estimated is NOT verifiable (INFERRED real-time)."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,re,os,urllib.request,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
u='https://www.clevelandfed.org/-/media/files/webcharts/inflationnowcasting/nowcast_month.json'
j=json.load(urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'ben@sack.io research'}),timeout=120))
rows=[];act=[]
for b in j:
    y,m=map(int,b['chart']['subcaption'].split('-'))
    for d in b['dataset']:
        name=d['seriesname'];isact=name.startswith('Actual ')
        for p in d['data']:
            if p.get('value','')=='':continue
            t=p['tooltext'].split('{br}');mm,dd=map(int,t[1].split('/'))
            yr=y+(1 if mm<m else 0)
            r=dict(ref_month=pd.Timestamp(y,m,1),asof_date=pd.Timestamp(yr,mm,dd),series=name.replace('Actual ','').replace(' Inflation',''),value=float(p['value']))
            (act if isact else rows).append(r)
n=pd.DataFrame(rows);a=pd.DataFrame(act)
n['available_at']=(n.asof_date+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
n['captured_at']=pd.Timestamp.now(tz='UTC')
P=D+'cleveland_nowcast.parquet'
if os.path.exists(P):
    o=pd.read_parquet(P);k=['ref_month','asof_date','series']
    n=pd.concat([o,n[~n.set_index(k).index.isin(o.set_index(k).index)]],ignore_index=True)
n=n.sort_values(['ref_month','asof_date','series']).reset_index(drop=True)
n.to_parquet(P,index=False);a.to_parquet(D+'cleveland_nowcast_actuals.parquet',index=False)
print(len(n),n.series.value_counts().to_dict(),n.ref_month.min().date(),n.ref_month.max().date(),n.asof_date.max().date(),'actuals',len(a))
