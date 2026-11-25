#!/usr/bin/env python3
"""landing_log: first time day D became readable in each daily file, for release-time evidence (quantum-reviewer 11-25: releases
must be the max MEASURED landing, >=20 sessions). Each run reads max(date) of each file; when it moves past the last logged date,
appends  dataset, session, first_seen_et, file_mtime_et  to data/registry/landing_log.tsv. first_seen is <= 5 min late (loop
cadence); file_mtime is the exact write. Run every 5 min 17:00-21:59 ET weekdays from massive-loop (jobs.tsv)."""
import os, datetime as dt
import pyarrow.parquet as pq, pyarrow.compute as pc
from zoneinfo import ZoneInfo
ET = ZoneInfo('America/New_York'); R = '/mnt/nas/data/code/forks/mcp_polygon/data/'
FILES = {'stock_day_aggs_unadj': R + 'refdata/stock_day_aggs_unadj.parquet',
         'stock_day_aggs_adj': R + 'refdata/stock_day_aggs_adj.parquet',
         'stock_day_aggs_adj_v2': R + 'refdata/stock_day_aggs_adj_v2.parquet'}
LOG = R + 'registry/landing_log.tsv'
seen = {}
if os.path.exists(LOG):
    for l in open(LOG):
        f = l.rstrip('\n').split('\t')
        if f[0] != 'dataset' and len(f) >= 2: seen[f[0]] = max(seen.get(f[0], ''), f[1])
now = dt.datetime.now(ET); out = []
for n, p in FILES.items():
    if not os.path.exists(p): continue
    try: d = str(pc.max(pq.read_table(p, columns=['date'])['date']).as_py())[:10]
    except Exception as e: print('landing_log', n, 'unreadable', e); continue
    if d > seen.get(n, ''):
        mt = dt.datetime.fromtimestamp(os.path.getmtime(p), ET)
        out.append(f"{n}\t{d}\t{now.isoformat(timespec='seconds')}\t{mt.isoformat(timespec='seconds')}\n")
if out:
    new = not os.path.exists(LOG)
    with open(LOG, 'a') as f:
        if new: f.write('dataset\tsession\tfirst_seen_et\tfile_mtime_et\n')
        f.writelines(out)
print('landing_log', len(out), 'new')
