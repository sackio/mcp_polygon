#!/usr/bin/env python3
"""alfred_icsa_first_print: initial jobless claims (ICSA, SA) first release per reference week from ALFRED vintages, 2003+.
Cols: release_date (ALFRED realtime_start of the first vintage containing the week), reference_week (week-ending Saturday), first_print,
prior_week_as_published (value of the previous reference week in the vintage in effect on release_date, i.e. the revised prior week), prior_week_first_print.
Also writes alfred_icsa_vintages (all raw ALFRED rows). FRED_API_KEY read from mind/.env, never printed."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,os,re,urllib.request,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
u=f'https://api.stlouisfed.org/fred/series/observations?series_id=ICSA&file_type=json&realtime_start=2002-12-01&realtime_end=9999-12-31&observation_start=2002-12-01&limit=100000&api_key={fk}'
v=pd.DataFrame(json.load(urllib.request.urlopen(u,timeout=120))['observations']);v=v[v.value!='.'].copy()
v['value']=v.value.astype(float);v=v[['date','realtime_start','realtime_end','value']];v['series']='ICSA'
for c in('date','realtime_start'):v[c]=pd.to_datetime(v[c])
v['realtime_end']=v.realtime_end.astype(str)
v=v.sort_values(['date','realtime_start']).reset_index(drop=True)
fp=v.groupby('date').first().reset_index()
out=fp.rename(columns={'date':'reference_week','realtime_start':'release_date','value':'first_print'})[['release_date','reference_week','first_print']]
# vintage in effect on release_date for prior week
vv=v.copy();vv['re']=pd.to_datetime(vv.realtime_end.replace('9999-12-31','2262-01-01'))
fpm=out.set_index('reference_week').first_print
rows=[]
for r in out.itertuples():
    pw=r.reference_week-pd.Timedelta(days=7)
    x=vv[(vv.date==pw)&(vv.realtime_start<=r.release_date)&(vv.re>=r.release_date)]
    rows.append((x.value.iloc[-1] if len(x) else float('nan'),fpm.get(pw,float('nan'))))
out['prior_week_as_published']=[a for a,b in rows];out['prior_week_first_print']=[b for a,b in rows]
out=out[out.reference_week>='2003-01-01'].reset_index(drop=True)
out.to_parquet(D+'alfred_icsa_first_print.parquet',index=False);v.to_parquet(D+'alfred_icsa_vintages.parquet',index=False)
print(len(out),out.reference_week.min().date(),out.reference_week.max().date(),'prior NaN',out.prior_week_as_published.isna().sum())
print(out.tail(3).to_string());print(out.release_date.dt.dayofweek.value_counts().to_dict())
