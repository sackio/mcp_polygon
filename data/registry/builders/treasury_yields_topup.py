"""Top up refdata/treasury_yields_daily.parquet with same-day rows from apis us-treasury-yield-curve (Treasury par yield curve). Appends only dates > current max; maps 1M,3M,1Y,2Y,5Y,10Y,30Y to the file's columns (checked equal to the Massive-sourced values on 2026-10-14/15). Atomic write. Run daily (refresh_misc 07:00 ET, previous close)."""
import pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/treasury_yields_daily.parquet'
d=pd.read_parquet(P);mx=pd.Timestamp(d.date.max())
r=u.call('us-treasury-yield-curve',{'maxItems':30})
if r is None:print('FAIL');raise SystemExit(1)
M={'1M':'yield_1_month','3M':'yield_3_month','1Y':'yield_1_year','2Y':'yield_2_year','5Y':'yield_5_year','10Y':'yield_10_year','30Y':'yield_30_year'}
n=pd.DataFrame([x for x in r['items'] if x.get('dataset')=='parYieldCurve' and pd.Timestamp(x['date'])>mx])
if n.empty:print('up to date',mx.date());raise SystemExit(0)
o=pd.DataFrame({'date':pd.to_datetime(n.date)});
for k,v in M.items():o[v]=n[k].astype(d[v].dtype)

if d.date.dtype==object:o['date']=o.date.dt.strftime('%Y-%m-%d')
elif d.date.dt.tz is not None if hasattr(d.date,'dt') else False:o['date']=o.date.dt.tz_localize(d.date.dt.tz)
o['available_at']=[max(pd.Timestamp(str(x)[:10]+' 21:00',tz='America/New_York'),pd.Timestamp.now(tz='America/New_York').floor('s')) for x in o.date]   # max(D 21:00 ET, landed) (quantum-reviewer 4093064a)
o=o[list(d.columns)].sort_values('date');out=pd.concat([d,o],ignore_index=True)
out.to_parquet(P+'.part',index=False);import os;os.replace(P+'.part',P);print('added',len(o),'max',out.date.max())
