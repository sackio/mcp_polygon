#!/usr/bin/env python3
"""corp_action_vintages: append-only first-seen log for splits.parquet and ipos.parquet, which the MCP refresh rewrites with latest values only.
Every distinct version of a row (hash of ALL columns) is appended once to refdata/{splits,ipos}_vintages_v1.parquet with captured_at = when this
script first saw it (UTC). Rows are never rewritten or dropped. Entity key: splits = id; ipos = ticker|isin|issuer_name.
  first_seen_at per entity = min(captured_at)  -> for splits with a future execution_date this is the announcement-visibility time
  (Massive carries no declaration date). A row revised after first publication <=> >1 version per entity.
  baseline=True marks the first capture (2026-11-14): captured_at there means only "existed by then".
Run by benzinga_vintages.py (server5 cron 06:50 and 17:50 ET, after each MCP refdata refresh)."""
import os,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
now=pd.Timestamp.now(tz='UTC').floor('s')
for x,key in (('splits',lambda d:d['id'].astype(str)),('ipos',lambda d:d['ticker'].astype(str)+'|'+d['isin'].astype(str)+'|'+d['issuer_name'].astype(str))):
    src,out=R+f'{x}.parquet',R+f'{x}_vintages_v1.parquet'
    d=pd.read_parquet(src);assert len(d)>1000,(x,len(d))
    d['entity_key']=key(d)
    d['row_hash']=pd.util.hash_pandas_object(d[sorted(c for c in d.columns if c!='entity_key')].astype(str),index=False).astype('uint64')
    if os.path.exists(out):
        o=pd.read_parquet(out);seen=set(zip(o.entity_key,o.row_hash))
        new=d[[(a,h) not in seen for a,h in zip(d.entity_key,d.row_hash)]].copy();new['baseline']=False
    else:o=None;new=d.copy();new['baseline']=True
    new['captured_at']=now
    if len(new):
        z=new if o is None else pd.concat([o,new],ignore_index=True)
        z.to_parquet(out+'.part',index=False);os.replace(out+'.part',out)
    open(out+'.checked','w').write(str(now)+'\n')   # ran OK even when nothing new: build_catalog reads <path>.checked as freshness
    print(f'{x}: +{len(new)} versions ({"baseline" if o is None else "new/changed"}), total {len(new) if o is None else len(o)+len(new)}')
