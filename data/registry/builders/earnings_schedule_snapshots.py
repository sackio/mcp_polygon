#!/usr/bin/env python3
"""Append-only snapshots of benzinga_earnings_schedule (rows with date in [today, today+21d]) -> data/refdata/earnings_schedule_snapshots.parquet.
Run daily ~15:30 ET Mon-Fri. snapshot_at = UTC instant of the snapshot; last_updated kept as-is; src_mtime = mtime of the source file (UTC)."""
import os,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')
src=os.path.join(R,'benzinga_earnings_schedule.parquet');out=os.path.join(R,'earnings_schedule_snapshots.parquet')
now=pd.Timestamp.now(tz='UTC').floor('s')
d=pd.read_parquet(src)
t=pd.Timestamp.now(tz='America/New_York').normalize().tz_localize(None)
dd=pd.to_datetime(d['date']);d=d[(dd>=t)&(dd<=t+pd.Timedelta(days=21))].copy()
d['snapshot_at']=now;d['src_mtime']=pd.Timestamp(os.path.getmtime(src),unit='s',tz='UTC').floor('s')
if os.path.exists(out): d=pd.concat([pd.read_parquet(out),d],ignore_index=True)
d.to_parquet(out+'.tmp',index=False);os.replace(out+'.tmp',out)
print('snapshot',now,'rows added',len(d)-(len(pd.read_parquet(out)) if False else 0) if False else '', 'total',len(d))
