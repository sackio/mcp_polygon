#!/usr/bin/env python3
"""snapshot_inplace: dated, append-only snapshots of every registered single-file refdata parquet that is rewritten in place
(quantum-navigator 2026-11-14: the replay engine must serve each file as it stood on the sim date; dod-big used a 10-31 mapping on 10-30).

For each meta.json collection whose file is <= CAP_MB, on first sight and whenever its mtime moves, copies the bytes to
  refdata/_snapshots/<collection>/<YYYY-MM-DD>.parquet      (date = ET date of the source file's mtime)
Since 11-15 (quantum-data/alpaca settlement): one file per CONTENT change, refdata/_snapshots/<collection>/<YYYY-MM-DDTHHMM>.parquet
(ET time of the source mtime), written only when sha256 differs from the previous capture; every capture is listed in
<collection>/_captures.tsv (capture_at UTC = source mtime, file, sha256). Legacy <YYYY-MM-DD>.parquet files from 11-14/15 are listed
too (capture_at = copy time, <=10 min late). SERVING RULE (strict): newest capture with capture_at <= sim timestamp; with only a sim
date D, newest capture_at < D 00:00 ET. Resolver: data/registry/asof.py.
Collections over CAP_MB are listed in _snapshots/_index.tsv with snapshotted=no. Run every 10 min from massive-loop (jobs.tsv)."""
import json, os, shutil, sys, time, hashlib, datetime as dt
from zoneinfo import ZoneInfo
D = '/mnt/nas/data/code/forks/mcp_polygon/data/'; S = D + 'refdata/_snapshots/'; ET = ZoneInfo('America/New_York')
LIVE = '/mnt/server6_nvme_c/massive-refdata/'   # the live refdata where this host mounts it (stage-ckr publish 12-23 captured nothing: the backup still held the old file)
CAP_MB = float(os.environ.get('SNAP_CAP_MB', '50')); RECENT_D = 14
# 12-03 quantum-data (server7 n3 96%, 5.1 GB/day): a file over GAP_MB is captured at most once per GAP_H hours. A skipped version
# is never served early: a sim between two captures reads the OLDER capture (late, never early). The stamp is not updated on a
# skip, so the next pass after the gap captures the then-current file.
GAP_MB = float(os.environ.get('SNAP_GAP_MB', '5')); GAP_H = float(os.environ.get('SNAP_GAP_H', '2'))
# over the cap but read by replayed books with no available_at clip (thread-alpaca-1 for quantum-navigator, 2026-11-14); stock_day_aggs_adj: thread-tradedesk-11 for yc-book-fadeclose, 2026-11-18
# 11-25 quantum-data: stock_day_aggs_adj out of FORCE (1.94 GB/weekday); qd-adj-vintage keeps factor vintages, load(asof=) rebuilds adj from unadj;
# its _snapshots/<name>/_retired marker makes asof.resolve refuse sims after the last capture
# 11-27 quantum-data for thread-quantum-lab-5 (H5-IND-UF replay reads tw_half_spread_bps): stock_spread_daily_v1 available_at is a rule
# (D+1 04:00 ET) that precedes the real landing (~D+1 23:20, massive-spread-oc-daily 23:00); captures give the landing time. 174 MB/change
# 12-22 quantum-data 70c35d68: dollar_volume_rank_pit_v1 from 2015-12-01 is 105 MB and build_versions serves only captures
FORCE = {'benzinga_news_headlines_v2', 'stock_day_aggs_unadj', 'ticker_snapshots_monthend', 'stock_spread_daily_v1', 'dollar_volume_rank_pit_v1'}
def sha(f):
    h = hashlib.sha256()
    with open(f, 'rb') as x:
        for b in iter(lambda: x.read(1 << 22), b''): h.update(b)
    return h.hexdigest()
def last_sha(cap):
    L = [l.rstrip('\n').split('\t') for l in open(cap) if l.strip() and not l.startswith('capture_at')]
    return L[-1][2] if L else None
def backfill(od, cap):
    # legacy <date>.parquet snapshots (11-14..11-15): capture_at = the file's own mtime (copyfile keeps no source mtime; the copy
    # happened <=10 min after the source write, so this is <=10 min LATE, never early)
    rows = []
    for fn in sorted(os.listdir(od)):
        if fn.endswith('.parquet'):
            rows.append((dt.datetime.fromtimestamp(os.stat(od + fn).st_mtime, dt.timezone.utc).isoformat(timespec='seconds'), fn, sha(od + fn)))
    with open(cap + '.part', 'w') as f:
        f.write('capture_at\tfile\tsha256\n'); f.writelines('\t'.join(r) + '\n' for r in sorted(rows))
    os.replace(cap + '.part', cap)
m = json.load(open(D + 'registry/meta.json'))
# registered NON-refdata inputs (any format; Ben #alpaca/#tradedesk 11-15 central PIT store): name -> absolute path, snapshotted
# like refdata (no size cap: model/config files). The loop pod mounts each file's directory read-only (massive-loop.yaml).
EXT = {}; APPEND = {}
# APPEND-ONLY ROW-STAMPED LOGS (quantum-data/p6f 11-24: two cross_books_fills.jsonl were re-copied whole ~100x/day, 21 GB/day of 27):
# an input whose path is *.jsonl and whose known_at_rule is `col <c> ...` carries its own row timestamp and only grows (checked: each
# capture is a byte-prefix of the next). It is NOT copied; as-of = live file filtered on that column. The guard: if the file ever
# shrinks, one full capture is taken and the run says so, because a shrink means rows were rewritten and the row filter is no longer safe.
for l in open(D + 'registry/asof_inputs.tsv'):
    f = l.rstrip('\n').split('\t')
    if f[0] == 'name' or len(f) < 2: continue
    if f[1].endswith('.jsonl') and len(f) > 4 and f[4].startswith('col '): APPEND[f[0]] = f[4].split()[1]
    if f[1].endswith('/'):  # directory input (e.g. one file per date that may be rewritten): every regular file in it, non-recursive
        try: EXT.update({f'{f[0]}/{x}': f[1] + x for x in sorted(os.listdir(f[1])) if os.path.isfile(f[1] + x) and not x.startswith('.')})
        except OSError: pass
    else: EXT[f[0]] = f[1]
os.makedirs(S, exist_ok=True)
today = dt.datetime.now(ET).date().isoformat(); idx = []; n = 0
ONLY = set(filter(None, os.environ.get('SNAP_ONLY', '').split(',')))   # one-off forced capture of named collections (with SNAP_GAP_H=0)
for k, v in list(m.items()) + [(k, {'path': p, 'ext': True}) for k, p in EXT.items()]:
    if ONLY and k not in ONLY: continue
    p = v['path'] if v.get('ext') else D + (v.get('path') or f'refdata/{k}.parquet')
    if p.startswith(D + 'refdata/') and os.path.exists(LIVE + p[len(D + 'refdata/'):]): p = LIVE + p[len(D + 'refdata/'):]   # 12-23: off the loop pod D is the hourly NAS backup
    if not os.path.isfile(p) or (not v.get('ext') and not p.endswith('.parquet')): continue
    st = os.stat(p); mb = st.st_size / 1e6
    if not v.get('ext') and k not in FORCE and mb > CAP_MB and time.time() - st.st_mtime > RECENT_D * 86400: continue  # big and not rewritten lately: not an in-place set
    if not v.get('ext') and k not in FORCE and mb > CAP_MB: idx.append((k, round(mb), 'no (size)', p)); continue
    od = S + k + '/'; stamp = od + '.src_mtime'; cap = od + '_captures.tsv'
    if not v.get('ext') and (v.get('snapshot') is False):   # 12-07 navigator-8 e1ef6a4d: a row-stamped file built from dated records
        idx.append((k, round(mb), 'no (snapshot: false, row-stamped)', p)); continue   # builds from the catalog file; a capture would floor its rows
    if os.path.exists(od + '_retired'):   # 12-03 quantum-data (server7 n3 96%): a retired collection takes no more captures; asof.resolve
        idx.append((k, round(mb), 'no (retired)', p)); continue   # already refuses sims after the retire instant
    if k in APPEND:
        szf = od + '.src_size'; prev = int(open(szf).read()) if os.path.exists(szf) else 0
        os.makedirs(od, exist_ok=True)
        if not os.path.exists(od + '_append_log'): open(od + '_append_log', 'w').write(f'col\t{APPEND[k]}\n')
        open(szf, 'w').write(str(st.st_size))
        if st.st_size >= prev: idx.append((k, round(mb), f'no (append log: row filter on {APPEND[k]})', p)); continue
        print('APPEND LOG SHRANK', k, prev, '->', st.st_size, '- full capture taken; row filter unsafe until checked', flush=True)
    idx.append((k, round(mb), 'yes', p))
    os.makedirs(od, exist_ok=True)
    if not os.path.exists(cap): backfill(od, cap)
    if os.path.exists(stamp) and open(stamp).read().strip() == repr(st.st_mtime): continue
    if mb > GAP_MB and os.path.exists(cap):
        L = [l.split('\t')[0] for l in open(cap) if l[:2] == '20']
        if L and dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(L[-1]) < dt.timedelta(hours=GAP_H): continue
    if st.st_size == 0: continue  # 12-07 quantum-data: a source caught mid-rewrite (truncated to 0 bytes) is never a capture; next pass
    h = sha(p)
    if os.stat(p).st_mtime != st.st_mtime: continue  # source rewritten mid-hash: next pass
    prev = last_sha(cap)
    if h == prev: open(stamp, 'w').write(repr(st.st_mtime)); continue  # content unchanged (quantum-data 11-15: write only on sha change)
    at = dt.datetime.fromtimestamp(st.st_mtime, dt.timezone.utc)
    # 12-23: publish_gen runs this on server5, where refdata is the hourly NAS backup: it captured day-old copies of two VX files after
    # their newer captures. A source older than the newest capture is a stale copy, never a new version. The stamp is left alone.
    if os.path.exists(cap):
        N = max((l.split('\t')[0] for l in open(cap) if l[:2] == '20'), default='')
        if N and at.replace(microsecond=0) < dt.datetime.fromisoformat(N) - dt.timedelta(seconds=1): print('STALE SOURCE', k, 'mtime', at.isoformat(timespec='seconds'), 'older than capture', N, '- not captured', flush=True); continue
    name = at.astimezone(ET).strftime('%Y-%m-%dT%H%M') + (os.path.splitext(p)[1] or '.bin'); o = od + name; tmp = o + '.part'
    if os.path.exists(o):  # 11-24: two captures in one minute overwrote the first (feed_latency 30x, a cross_books log 3x); add seconds, never overwrite
        name = at.astimezone(ET).strftime('%Y-%m-%dT%H%M%S') + (os.path.splitext(p)[1] or '.bin'); o = od + name; tmp = o + '.part'
        if os.path.exists(o): print('CAPTURE NAME TAKEN', k, name, '- skipped, next pass', flush=True); continue
    shutil.copyfile(p, tmp)
    if os.stat(p).st_mtime != st.st_mtime or sha(tmp) != h: os.remove(tmp); continue  # rewritten mid-copy: next pass
    os.replace(tmp, o)
    with open(cap, 'a') as f: f.write(f"{at.isoformat(timespec='seconds')}\t{name}\t{h}\n")
    open(stamp, 'w').write(repr(st.st_mtime)); n += 1
if not ONLY:   # a filtered run must not truncate the index
    with open(S + '_index.tsv.part', 'w') as f:
        f.write('collection\tmb\tsnapshotted\tpath\n'); f.writelines(f'{a}\t{b}\t{c}\t{q}\n' for a, b, c, q in sorted(idx))
    os.replace(S + '_index.tsv.part', S + '_index.tsv')
print(dt.datetime.now(ET).isoformat(timespec='seconds'), 'snapshots written', n, 'collections', sum(x[2] == 'yes' for x in idx), 'over cap', sum(x[2] != 'yes' for x in idx), flush=True)
