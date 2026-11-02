#!/usr/bin/env python3
"""alfred_labor_retail_first_print: first-print (as first published) PAYEMS (NFP level, thousands, SA), UNRATE (%, SA), RSAFS (advance retail
& food services sales, $M, SA) per reference month from ALFRED vintages. Same shape as alfred_cpi_ppi_first_print plus first_change
(first_print minus prior month's value in the vintage in effect on first_release_date; PAYEMS = the published NFP change).
first_release_date = ALFRED realtime_start of first vintage containing the month (date only; time of day not in ALFRED; BLS 08:30 ET, Census 08:30 ET).
Also writes alfred_labor_retail_vintages (all raw rows). FRED_API_KEY read from mind/.env, never printed."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,re,urllib.request,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
V=[];O=[]
for s in('PAYEMS','UNRATE','RSAFS'):
    u=f'https://api.stlouisfed.org/fred/series/observations?series_id={s}&file_type=json&realtime_start=1990-01-01&realtime_end=9999-12-31&limit=100000&api_key={fk}'
    v=pd.DataFrame(json.load(urllib.request.urlopen(u,timeout=180))['observations']);v=v[v.value!='.'].copy()
    v['value']=v.value.astype(float);v['series']=s
    for c in('date','realtime_start'):v[c]=pd.to_datetime(v[c])
    v['realtime_end']=v.realtime_end.astype(str);v=v[['series','date','realtime_start','realtime_end','value']].sort_values(['date','realtime_start']).reset_index(drop=True)
    V.append(v)
    re_=pd.to_datetime(v.realtime_end.replace('9999-12-31','2262-01-01'))
    fp=v.groupby('date').first().reset_index()
    ch=[]
    for r in fp.itertuples():
        pm=r.date-pd.offsets.MonthBegin(1)
        x=v[(v.date==pm)&(v.realtime_start<=r.realtime_start)&(re_>=r.realtime_start)]
        ch.append(r.value-x.value.iloc[-1] if len(x) else float('nan'))
    o=fp.rename(columns={'realtime_start':'first_release_date','value':'first_print'})[['series','date','first_release_date','first_print']]
    o['first_change']=ch;O.append(o)
o=pd.concat(O,ignore_index=True);o=o[o.date>='1990-01-01'].reset_index(drop=True)
o.to_parquet(D+'alfred_labor_retail_first_print.parquet',index=False)
pd.concat(V,ignore_index=True).to_parquet(D+'alfred_labor_retail_vintages.parquet',index=False)
for s,g in o.groupby('series'):print(s,len(g),g.date.min().date(),g.date.max().date(),'chgNaN',g.first_change.isna().sum());print(g.tail(2).to_string())
