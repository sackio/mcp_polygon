#!/usr/bin/env python3
"""benzinga_vintages: append-only revision log for the Benzinga refdata files that the MCP refresh (refdata_refresh.py, 06:30/17:10 ET) upserts IN PLACE.
For each of benzinga_{guidance,ratings,earnings}_full.parquet: every distinct version of a row (benzinga_id + hash of ALL columns) is appended once to
refdata/benzinga_<x>_vintages_v1.parquet with captured_at = when this script first saw that version (UTC). Rows are never rewritten or dropped.
  first_seen_at per benzinga_id = min(captured_at); a row changed after first publication <=> its benzinga_id has >1 version.
  baseline=True marks the first capture (2026-11-09): captured_at there is NOT the publication time, only "existed by then". Use the vendor's
  last_updated for those, and only trust captured_at for versions with baseline=False.
landed_at (12-06, quantum-reviewer condition 03c6c41d via thread-tradedesk-109): the instant the version became READABLE in the
  file. New versions: stamped L before the write and the rename is held until the clock passes L (true by construction). Versions
  written before 12-06: captured_at + 900 s, the run_quiet --timeout cap of the benzinga-vintages job (a run that wrote finished
  within 900 s of its captured_at). Gate on landed_at, never captured_at (captured_at <= landing). The file's mtime is set AFTER the rename, so
  snapshot_inplace's capture_at (= source mtime), by which replay serves captures, is never before the version was readable.
Run after each refresh (server5 cron 06:50 and 17:30 ET via run_quiet). Usage: benzinga_vintages.py"""
import os,time,pandas as pd,pyarrow.parquet as pq
R=os.environ.get('VINT_DIR','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
now=pd.Timestamp.now(tz='UTC').floor('s')
DERIVED=('first_seen_utc','actual_avail_at','avail_basis')   # benzinga_first_seen.py (12-06): hashing them would log every row as a new version
for x in ('guidance','ratings','earnings'):
    src,out=R+f'benzinga_{x}_full.parquet',R+f'benzinga_{x}_vintages_v1.parquet'
    d=pd.read_parquet(src); d=d.drop(columns=[c for c in DERIVED if c in d.columns])   # derived by our builders, not vendor content
    d['row_hash']=pd.util.hash_pandas_object(d[sorted(c for c in d.columns)].astype(str),index=False).astype('uint64')
    if os.path.exists(out):
        o=pd.read_parquet(out);seen=set(zip(o.benzinga_id.astype(str),o.row_hash))
        new=d[[ (str(a),h) not in seen for a,h in zip(d.benzinga_id,d.row_hash)]].copy();new['baseline']=False
    else:o=None;new=d.copy();new['baseline']=True
    new['captured_at']=now
    if o is not None and 'landed_at' not in o.columns: o['landed_at']=o.captured_at+pd.Timedelta(seconds=900)
    if len(new):
        while True:
            t0=time.time(); land=pd.Timestamp.now(tz='UTC').ceil('s')+pd.Timedelta(seconds=30); new['landed_at']=land
            if o is None or 'available_at' in o.columns: new['available_at']=land   # quantum-data p1b5: report-time backfill owns old rows; new rows visible at landing
            z=new if o is None else pd.concat([o,new],ignore_index=True)
            z.to_parquet(out+'.part',index=False)
            if pd.Timestamp.now(tz='UTC')<land: break
            print(f'{x}: write overran landed_at {land}, restamping')   # never rename a file whose stamp is already past
        time.sleep(max(0.0,(land-pd.Timestamp.now(tz='UTC')).total_seconds())+0.5); os.replace(out+'.part',out); os.utime(out,None)   # mtime >= rename: snapshot_inplace stamps capture_at = source mtime, and replay serves captures by it
    elif o is not None and 'landed_at' not in pq.read_schema(out).names:   # one-time backfill: rows already visible, no new data
        o.to_parquet(out+'.part',index=False); os.replace(out+'.part',out); os.utime(out,None)
    tot=len(new) if o is None else len(o)+len(new)
    print(f'{x}: +{len(new)} versions ({"baseline" if o is None else "new/changed"}), total {tot}')
if os.environ.get('VINT_DIR'): raise SystemExit(0)   # test run: no side jobs
import subprocess as _sp,sys as _sy  # splits/ipos first-seen log rides the same schedule (2026-11-14)
_sp.run([_sy.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'ipos_refresh.py')],check=False)   # ipos.parquet had no builder (frozen 10-05) -> 11-21
_sp.run([_sy.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'corp_action_vintages.py')],check=False)
