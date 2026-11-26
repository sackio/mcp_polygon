#!/usr/bin/env python3
"""day_aggs_adj_final: rebuild stock_day_aggs_adj + stock_day_aggs_adj_v2 after massive-day-aggs-final rewrote stock_day_aggs_unadj,
and log landing evidence. Skips (exit 0) unless unadj is newer than adj. On success appends stock_day_aggs_adj@final and
stock_day_aggs_adj_v2@final rows to data/registry/landing_log.tsv for every stock_day_aggs_unadj@final row logged after the old
adj mtime (the sessions this rebuild carries). CronJob massive-day-aggs-adj after each finalize run (quantum-reviewer f9e54e5).
Every run (skip or rebuild) then writes data/refdata/_day_aggs_final_through.json: the latest session D that has stock_day_aggs_unadj@final,
stock_day_aggs_adj@final and stock_day_aggs_adj_v2@final rows in landing_log.tsv, with when each landed, so a consumer can gate on
"D is final" instead of on the clock (quantum-lab 11-26: 11-25 landed 02:22/02:40, after the 01:15/01:35 tries). Rewritten only on change."""
import json, os, subprocess, sys
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'; D = R + 'data/refdata/'; LOG = R + 'data/registry/landing_log.tsv'
ET = 'America/New_York'
NEED = ('stock_day_aggs_unadj', 'stock_day_aggs_adj', 'stock_day_aggs_adj_v2')


def mt(f): return pd.Timestamp(os.stat(D + f).st_mtime, unit='s', tz='UTC').tz_convert(ET)


def marker():
    got = {}
    for l in open(LOG):
        f = l.rstrip('\n').split('\t')
        if len(f) >= 3 and f[0].endswith('@final'): got.setdefault(f[1], {})[f[0][:-6]] = f[2]
    full = sorted(s for s, v in got.items() if all(k in v for k in NEED))
    if not full: return
    m = {'date': full[-1], 'landed_et': {k: got[full[-1]][k] for k in NEED},
         'source': 'data/registry/landing_log.tsv @final rows (day_aggs_finalize.py + day_aggs_adj_final.py)'}
    p = D + '_day_aggs_final_through.json'
    old = json.load(open(p)) if os.path.exists(p) else {}
    if (old.get('date'), old.get('landed_et')) == (m['date'], m['landed_et']): return
    m['written_utc'] = pd.Timestamp.now(tz='UTC').isoformat(timespec='seconds')
    json.dump(m, open(p + '.tmp', 'w'), indent=1); os.replace(p + '.tmp', p); print('ADJ_FINAL marker', m['date'], flush=True)


u, a0 = mt('stock_day_aggs_unadj.parquet'), mt('stock_day_aggs_adj.parquet')
if u <= a0:
    print('ADJ_FINAL skip: unadj', u.isoformat(timespec='seconds'), '<= adj', a0.isoformat(timespec='seconds')); marker(); sys.exit(0)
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
print('ADJ_FINAL rebuilt; sessions', sorted(set(sess))); marker()
