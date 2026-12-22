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
sys.exit(1 if stuck else 0)
