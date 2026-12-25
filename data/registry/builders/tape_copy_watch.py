#!/usr/bin/env python3
"""tape_copy_watch (navigator 12-22, massive/p13j): FAIL + DM massive and quantum-navigator when a publisher tape-cache copy makes no
progress for STALL_S (default 300 s). A copy writes CACHE/<day>/<file>.partial by pwrite every 8 MiB chunk (store_tape._copy_capped,
<= ~1 s apart at QF_TAPE_COPY_MBPS 10), so a .partial whose mtime is older than STALL_S is a stuck copy. Its size proves nothing:
_copy_capped ftruncates to the full size first (12-22 17:25Z: two full-size .partial files sat 38 min, no `copied`, no `cache copy
failed`; only a publisher restart cleared the queue). Stateless: DMs when the age first crosses STALL_S, then once per REPEAT_S.
usage: tape_copy_watch.py [--cache /cache] [--dry]   exit 1 when anything is stuck."""
import argparse, glob, json, os, sys, time, urllib.request
ap = argparse.ArgumentParser(); ap.add_argument('--cache', default=os.environ.get('CACHE', '/cache')); ap.add_argument('--dry', action='store_true')
a = ap.parse_args()
STALL_S, REPEAT_S, EVERY_S = int(os.environ.get('STALL_S', 300)), int(os.environ.get('REPEAT_S', 1800)), int(os.environ.get('EVERY_S', 300))
LOW_GB = float(os.environ.get('LOW_GB', 3))
if not os.path.isdir(a.cache) or not os.listdir(a.cache):   # an empty mount reads as "nothing stuck": refuse it
    print(f'tape_copy_watch: ALERT {a.cache} missing or empty'); sys.exit(2)
now, stuck = time.time(), []
for p in glob.glob(os.path.join(a.cache, '*', '*.partial')):
    try: st = os.stat(p)
    except FileNotFoundError: continue   # renamed between glob and stat: it finished
    age = now - st.st_mtime
    if age >= STALL_S: stuck.append((age, st.st_size, p))
for age, size, p in sorted(stuck, reverse=True): print(f'STUCK {age:.0f}s {size} {p}')
print(f'tape_copy_watch: {"RED" if stuck else "GREEN"} {len(stuck)} stuck .partial (no byte for >= {STALL_S}s)', flush=True)
due = [s for s in stuck if s[0] < STALL_S + EVERY_S or (s[0] - STALL_S) % REPEAT_S < EVERY_S]
if due and not a.dry:
    txt = ('publisher tape copier stuck: %d .partial with no byte written for >= %ds (oldest %.0f min): %s. Queued copies behind it '
           'wait; only a publisher-replay-s5-0 restart clears it (qfk, navigator go).' %
           (len(stuck), STALL_S, stuck[0][0] / 60 if stuck else 0, '; '.join(os.path.relpath(p, a.cache) for _, _, p in sorted(stuck, reverse=True)[:3])))
    body = {'to': ['massive', 'quantum-navigator'], 'from': 'massive-tape-copy-watch', 'subject': 'tape copy stuck', 'content': txt, 'priority': 'warning'}
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages', json.dumps(body).encode(),
                                                  {'Content-Type': 'application/json'}), timeout=30)
# A whole-day stock file (12-23 18:01 ET: a sub of > 64 tickers, or lists merged past 64, copied 17 GB and 45 sessions were evicted) or space
# near the publisher's eviction line (QF_TAPE_CACHE_MIN_FREE_GB 2). DM massive once per file. Low space alone is no alert (12-25: every 5 min
# while evictions took only days that may go): the publisher drops the least recently used day first, so DM, at most once per REPEAT_S, when a
# KEEP day (quantum-navigator 75a82f11: 10-29..12-04 until its rerun list ends; 10-28 = warm-up) is gone, or space is low with < SPARE_MIN other days left.
whole = []
for p in glob.glob(os.path.join(a.cache, '*', '*ts-sorted__us_stocks_sip__*')):
    try: st = os.stat(p)
    except FileNotFoundError: continue
    if st.st_size > 5e8: whole.append((now - st.st_mtime, st.st_size, p))
v = os.statvfs(a.cache); free = v.f_bavail * v.f_frsize / 1e9; low = free < LOW_GB
import datetime as dt
lo, _, hi = os.environ.get('KEEP', '2026-10-28..2026-12-04').partition('..'); SPARE_MIN = int(os.environ.get('SPARE_MIN', 3))
OFF = set(os.environ.get('KEEP_OFF', '2026-11-26').split(','))   # weekdays with no session
d0 = dt.date.fromisoformat(lo); keep = [d0 + dt.timedelta(i) for i in range((dt.date.fromisoformat(hi) - d0).days + 1)]
keep = {str(d) for d in keep if d.weekday() < 5} - OFF
has = {d for d in os.listdir(a.cache) if len(d) == 10 and any(n.startswith('mnt__nas__data__quantum__zticker__us_stocks_sip__') for n in os.listdir(os.path.join(a.cache, d)))}
lost, spare = sorted(keep - has), len(has - keep)
space = (lost or (low and spare < SPARE_MIN)) and now % REPEAT_S < EVERY_S
new = [w for w in whole if w[0] < EVERY_S]
print(f'tape_copy_watch: {len(whole)} whole-day stock files ({len(new)} new), {free:.1f} GB free{" LOW" if low else ""}, keep days lost {lost or "none"}, {spare} other days left', flush=True)
if (new or space) and not a.dry:
    txt = f'tape cache: {free:.1f} GB free (the publisher evicts sessions near 2 GB); new whole-day stock files: ' + ('; '.join(f'{os.path.relpath(p, a.cache)} {s / 1e9:.1f} GB' for _, s, p in new) or 'none') + f'; needed days missing: {", ".join(lost) or "none"}; days that may still go: {spare}'
    body = {'to': 'massive', 'from': 'massive-tape-copy-watch', 'subject': 'tape cache space', 'content': txt, 'priority': 'warning'}
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages', json.dumps(body).encode(),
                                                  {'Content-Type': 'application/json'}), timeout=30)
sys.exit(1 if stuck else 0)
