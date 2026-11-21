#!/usr/bin/env python3
"""benzinga_vintages: append-only revision log for the Benzinga refdata files that the MCP refresh (refdata_refresh.py, 06:30/17:10 ET) upserts IN PLACE.
For each of benzinga_{guidance,ratings,earnings}_full.parquet: every distinct version of a row (benzinga_id + hash of ALL columns) is appended once to
refdata/benzinga_<x>_vintages_v1.parquet with captured_at = when this script first saw that version (UTC). Rows are never rewritten or dropped.
  first_seen_at per benzinga_id = min(captured_at); a row changed after first publication <=> its benzinga_id has >1 version.
  baseline=True marks the first capture (2026-11-09): captured_at there is NOT the publication time, only "existed by then". Use the vendor's
  last_updated for those, and only trust captured_at for versions with baseline=False.
Run after each refresh (server5 cron 06:50 and 17:30 ET via run_quiet). Usage: benzinga_vintages.py"""
import os,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
now=pd.Timestamp.now(tz='UTC').floor('s')
for x in ('guidance','ratings','earnings'):
    src,out=R+f'benzinga_{x}_full.parquet',R+f'benzinga_{x}_vintages_v1.parquet'
    d=pd.read_parquet(src)
    d['row_hash']=pd.util.hash_pandas_object(d[sorted(c for c in d.columns)].astype(str),index=False).astype('uint64')
    if os.path.exists(out):
        o=pd.read_parquet(out);seen=set(zip(o.benzinga_id.astype(str),o.row_hash))
        new=d[[ (str(a),h) not in seen for a,h in zip(d.benzinga_id,d.row_hash)]].copy();new['baseline']=False
    else:o=None;new=d.copy();new['baseline']=True
    new['captured_at']=now
    if len(new):
        z=new if o is None else pd.concat([o,new],ignore_index=True)
        z.to_parquet(out+'.part',index=False);os.replace(out+'.part',out)
    tot=len(new) if o is None else len(o)+len(new)
    print(f'{x}: +{len(new)} versions ({"baseline" if o is None else "new/changed"}), total {tot}')
import subprocess as _sp,sys as _sy  # splits/ipos first-seen log rides the same schedule (2026-11-14)
_sp.run([_sy.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'ipos_refresh.py')],check=False)   # ipos.parquet had no builder (frozen 10-05) -> 11-21
_sp.run([_sy.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'corp_action_vintages.py')],check=False)
