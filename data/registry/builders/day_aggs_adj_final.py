#!/usr/bin/env python3
"""day_aggs_adj_final: rebuild stock_day_aggs_adj + stock_day_aggs_adj_v2 after massive-day-aggs-final rewrote stock_day_aggs_unadj,
and log landing evidence. Skips (exit 0) unless unadj is newer than adj. On success appends stock_day_aggs_adj@final and
stock_day_aggs_adj_v2@final rows to data/registry/landing_log.tsv for every stock_day_aggs_unadj@final row logged after the old
adj mtime (the sessions this rebuild carries). CronJob massive-day-aggs-adj after each finalize run (quantum-reviewer f9e54e5)."""
import os, subprocess, sys
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'; D = R + 'data/refdata/'; LOG = R + 'data/registry/landing_log.tsv'
ET = 'America/New_York'
def mt(f): return pd.Timestamp(os.stat(D + f).st_mtime, unit='s', tz='UTC').tz_convert(ET)
u, a0 = mt('stock_day_aggs_unadj.parquet'), mt('stock_day_aggs_adj.parquet')
if u <= a0:
    print('ADJ_FINAL skip: unadj', u.isoformat(timespec='seconds'), '<= adj', a0.isoformat(timespec='seconds')); sys.exit(0)
for b, t in (('build_stock_day_aggs_adj.py', 1800), ('stock_day_aggs_adj_v2.py', 2400)):
    r = subprocess.call(['timeout', str(t), sys.executable, '-u', R + 'data/registry/builders/' + b], cwd=R)
    if r: sys.exit(r)
sess = []
for l in open(LOG):
    f = l.rstrip('\n').split('\t')
    if len(f) >= 3 and f[0] == 'stock_day_aggs_unadj@final' and pd.Timestamp(f[2]) > a0: sess.append(f[1])
now = pd.Timestamp.now(tz=ET).isoformat(timespec='seconds')
rows = [f"{ds}@final\t{s}\t{now}\t{mt(ds + '.parquet').isoformat(timespec='seconds')}\n" for s in sorted(set(sess)) for ds in ('stock_day_aggs_adj', 'stock_day_aggs_adj_v2')]
open(LOG, 'a').writelines(rows)
print('ADJ_FINAL rebuilt; sessions', sorted(set(sess)))
