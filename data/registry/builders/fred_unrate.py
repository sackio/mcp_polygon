#!/usr/bin/env python3
"""fred_unrate_all_vintages + fred_unrate_vintages: ALFRED UNRATE, every vintage (quantum-data 11-15, navigator 02:23: both were
one-off builds from 10-10 with no builder, frozen at the 2026-10-02 release). Full rebuild each run (2,200 rows, one request).
fred_unrate_all_vintages cols: obs_month, realtime_start, realtime_end ('9999-12-31' = current), value (all ISO date strings).
fred_unrate_vintages cols: obs_month, value_first (first print), release_date (its realtime_start), value_latest (current vintage),
lag_days (release_date - obs_month). Missing values ('.') dropped. FRED_API_KEY read from mind/.env, never printed.
--check: build, compare with the existing files, print the differences, exit 1 if any row the old file holds changed other than an
open vintage (realtime_end 9999-12-31) being closed by a newer release; no write."""
import json,re,sys,os,urllib.request,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
u=f'https://api.stlouisfed.org/fred/series/observations?series_id=UNRATE&file_type=json&realtime_start=1776-07-04&realtime_end=9999-12-31&limit=100000&api_key={fk}'
ob=json.load(urllib.request.urlopen(u,timeout=180))['observations']
a=pd.DataFrame([(o['date'],o['realtime_start'],o['realtime_end'],float(o['value'])) for o in ob if o['value']!='.'],columns=['obs_month','realtime_start','realtime_end','value']).sort_values(['obs_month','realtime_start']).reset_index(drop=True)
g=a.groupby('obs_month');v=pd.DataFrame({'value_first':g.value.first(),'release_date':g.realtime_start.first(),'value_latest':g.value.last()}).reset_index()
v['lag_days']=(pd.to_datetime(v.release_date)-pd.to_datetime(v.obs_month)).dt.days.astype('int64')
A,V=D+'fred_unrate_all_vintages.parquet',D+'fred_unrate_vintages.parquet'
if '--check' in sys.argv:
    oa=pd.read_parquet(A);k=oa.merge(a,on=['obs_month','realtime_start'],how='left',suffixes=('_o','_n'))
    gone=k[k.value_n.isna()];chg=k[k.value_n.notna()&(k.value_o!=k.value_n)];end=k[k.value_n.notna()&(k.realtime_end_o!=k.realtime_end_n)]
    bad_end=end[end.realtime_end_o!='9999-12-31']
    print('old rows',len(oa),'new rows',len(a),'| old rows missing in new',len(gone),'value changed',len(chg),'end changed',len(end),'(of which not an open vintage closing:',len(bad_end),')')
    print('new rows not in old:',len(a)-len(k)+len(gone));print(a[a.realtime_start>oa.realtime_start.max()].to_string())
    ov=pd.read_parquet(V);m=ov.merge(v,on='obs_month',how='left',suffixes=('_o','_n'))
    print('vintages: old',len(ov),'new',len(v),'first-print changed',int((m.value_first_o!=m.value_first_n).sum()),'release_date changed',int((m.release_date_o!=m.release_date_n).sum()),'latest changed',int((m.value_latest_o!=m.value_latest_n).sum()))
    sys.exit(1 if len(gone) or len(chg) or len(bad_end) or (m.value_first_o!=m.value_first_n).any() or (m.release_date_o!=m.release_date_n).any() else 0)
for df,p in ((a,A),(v,V)): df.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p)
print('fred_unrate_all_vintages',len(a),'rows, newest release',a.realtime_start.max(),'| fred_unrate_vintages',len(v),'months, last',v.obs_month.max())
