# Incremental append of new daily forex flatfiles (.cache/flatfiles) to refdata/fx_minute_2024_v2.parquet. Idempotent.
import pandas as pd,glob,os
R='/mnt/nas/data/code/forks/mcp_polygon/'
C=R+'.cache/flatfiles/';O=R+'data/refdata/fx_minute_2024_v2.parquet'
T=None  # ticker set = whatever v2 already holds (tv_fx_minute was retired)
b=pd.read_parquet(O);T=sorted(b.ticker.unique());last=b.ts.max().strftime('%Y-%m-%d')
new=[]
for f in sorted(glob.glob(C+'global_forex_minute_aggs_v1_*.csv.gz')):
    if f[-17:-7]<=last: continue
    x=pd.read_csv(f);x=x[x.ticker.isin(T)]
    if len(x): new.append(x)
if not new: print('no new days; last',last);raise SystemExit
n=pd.concat(new);n['ts']=pd.to_datetime(n.window_start,unit='ns',utc=True);n=n.rename(columns={'transactions':'ticks'})
o=pd.concat([b,n[b.columns]]).drop_duplicates(['ticker','ts']).sort_values(['ticker','ts'])
o.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);print(len(n),'rows added; max',o.ts.max())
