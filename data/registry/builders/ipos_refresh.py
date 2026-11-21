#!/usr/bin/env python3
"""ipos_refresh: rebuild refdata/ipos.parquet (latest values, all IPOs) from Massive /vX/reference/ipos.
ipos.parquet had no builder and sat frozen from 2026-10-05 (quantum-data trace 11-15), which also froze ipos_vintages_v1.
Runs from benzinga_vintages.py just before corp_action_vintages.py, so every new or revised IPO row reaches the vintage log.
Refuses to write if the pull returns fewer rows than the file it replaces (a short page set is a failed pull, not news)."""
import os,re,time,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/'
OUT=R+'data/refdata/ipos.parquet'
K=re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
H={'Authorization':'Bearer '+K}
url,params,rows='https://api.massive.com/vX/reference/ipos',{'limit':1000,'order':'asc','sort':'listing_date'},[]
while url:
    for k in range(5):
        try:
            r=requests.get(url,params=params,headers=H,timeout=60)
            if r.status_code==200: break
        except requests.RequestException: pass
        time.sleep(2**k)
    else: raise SystemExit(f'ipos: page failed after retries ({url.split("?")[0]})')
    j=r.json();rows+=j.get('results') or [];url=j.get('next_url');params=None
d=pd.DataFrame(rows)
old=pd.read_parquet(OUT) if os.path.exists(OUT) else None
if old is not None:
    if len(d)<len(old): raise SystemExit(f'ipos: pull returned {len(d)} rows < existing {len(old)}; not written')
    for c in old.columns:
        if c not in d: d[c]=None
    d=d[list(old.columns)+[c for c in d.columns if c not in old.columns]]
    for c in old.columns:
        if str(old[c].dtype).startswith('float'): d[c]=pd.to_numeric(d[c],errors='coerce').astype('float64')
        elif old[c].dtype==object: d[c]=d[c].where(d[c].isna(),d[c].astype(str))
d.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT)
print(f'ipos: {len(d)} rows (was {0 if old is None else len(old)}), max last_updated {d["last_updated"].max()}')
