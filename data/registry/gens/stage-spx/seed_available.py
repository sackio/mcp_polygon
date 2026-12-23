"""One-time: sp_index_changes rows dated 2026-10-01 on get available_at = max(effective date 00:00 ET, fetched_at of the first capture that held them);
rows already in the first capture (2026-11-14) keep the effective date. Run before the first run of the new builder. Usage: seed_available.py <dir>"""
import os,sys,pandas as pd
D=sys.argv[1]+'/';SN='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/sp_index_changes/'
fs=sorted(f for f in os.listdir(SN) if f.endswith('.parquet'));first={}
for i,f in enumerate(fs):
    x=pd.read_parquet(SN+f);x=x[x.date>='2026-10-01']
    for r in x.itertuples():
        for side in('added','removed'):
            v=getattr(r,side+'_symbol')
            if isinstance(v,str):first.setdefault((r.index_code,side,v,r.date),None if i==0 else r.fetched_at)
c=pd.read_parquet(D+'sp_index_changes.parquet');n=0
for k,r in c[c.date>='2026-10-01'].iterrows():
    t=[first.get((r.index_code,s,r[s+'_symbol'],r.date)) for s in('added','removed') if isinstance(r[s+'_symbol'],str)];t=[x for x in t if x is not None]
    if t and max(t)>r.available_at:c.loc[k,'available_at']=max(t).floor('us');n+=1
c.to_parquet(D+'sp_index_changes.parquet.part',index=False);os.replace(D+'sp_index_changes.parquet.part',D+'sp_index_changes.parquet');print('restamped',n)
