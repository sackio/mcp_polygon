#!/usr/bin/env python3
"""cache_copy: one-way copy of the repo's .cache (NAS) to server6 fast6c/massive-state/cache, the new home of the state files
(system 12-19 bb1f68e3, part 2). Conditions: <=10 MB/s, temp + rename, no deletes, one run at a time (flock on the destination),
paused (not skipped) while more than 60 nfsd threads wait on the NAS, stops itself before CC_LIMIT_S; a later run copies only files
whose size or mtime differs. Runs as Job massive/massive-cache-copy-<date>. From 12-20 the direction reverses: massive-loop row cache_backup
copies massive-state/cache back to the NAS .cache hourly (CC_SRC/CC_DST/CC_LOCK swapped). plan:P20"""
import fcntl, os, re, sys, time
SRC = os.environ.get('CC_SRC', '/nas-cache'); DST = os.environ.get('CC_DST', '/state/cache'); RATE = float(os.environ.get('CC_MB_S', '10')) * 1e6
LIMIT_S = float(os.environ.get('CC_LIMIT_S', '20000')); MAX_WAITING = int(os.environ.get('CC_MAX_WAITING', '60'))
WFILE = os.environ.get('CC_WAITING_FILE', '/refdata/_nas_backup/nfsd_waiting.txt')


def waiting():
    try: return int(re.search(r'nfsd waiting: *(\d+)', open(WFILE).read()).group(1)) if time.time() - os.stat(WFILE).st_mtime < 900 else None
    except (OSError, AttributeError): return None


def main():
    if not os.path.isdir(SRC) or not os.listdir(SRC): sys.exit(f'cache_copy: {SRC} empty or missing: the NAS is not mounted there')
    os.makedirs(DST, exist_ok=True); lock = open(os.environ.get('CC_LOCK') or os.path.join(os.path.dirname(DST.rstrip('/')), '.cache_copy.lock'), 'w')
    try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError: print('cache_copy: another run holds the lock'); return 0
    t0 = due = time.monotonic(); n = same = by = errors = paused = newer = 0; last_check = 0
    def gate():
        nonlocal paused, last_check
        if time.monotonic() - last_check < 30: return
        while True:
            w = waiting(); last_check = time.monotonic()
            if w is not None and w <= MAX_WAITING: return
            paused += 60; print(f'cache_copy: paused, nfsd waiting {w}', flush=True); time.sleep(60)
    for root, ds, fs in os.walk(SRC):
        ds.sort()
        for f in sorted(fs):
            if time.monotonic() - t0 > LIMIT_S: print('cache_copy: time limit, the next run continues'); break
            a = os.path.join(root, f); b = os.path.join(DST, os.path.relpath(a, SRC))
            try:
                s = os.stat(a, follow_symlinks=False)
                if not os.path.isfile(a) or os.path.islink(a): continue
                try: d = os.stat(b)
                except FileNotFoundError: d = None
                if d and d.st_size == s.st_size and int(d.st_mtime) == int(s.st_mtime): same += 1; continue
                if d and int(d.st_mtime) > int(s.st_mtime): newer += 1; continue   # a host writer updated DST after SRC: never clobber it with an older copy (12-20 watchdog_status.json)
                os.makedirs(os.path.dirname(b), exist_ok=True); tmp = b + '.part'
                for _ in range(3):   # stat after the pause, not before: a file rewritten during a pause is not an error (12-23 nws_alerts_live_seen.json)
                    gate(); s = os.stat(a, follow_symlinks=False); k = 0
                    with open(a, 'rb') as fi, open(tmp, 'wb') as fo:
                        while (c := fi.read(4 << 20)):
                            fo.write(c); k += len(c); by += len(c); now = time.monotonic(); due = max(due, now) + len(c) / RATE; time.sleep(due - now); gate()
                    ok = k == s.st_size and os.stat(a).st_mtime_ns == s.st_mtime_ns
                    if ok: break
                if not ok: os.remove(tmp); errors += 1; print('CHANGED while read 3 times, next run:', a, flush=True); continue
                os.utime(tmp, ns=(s.st_atime_ns, s.st_mtime_ns)); os.chmod(tmp, s.st_mode & 0o777); os.replace(tmp, b); n += 1
            except OSError as x: errors += 1; print('ERR', a, x, flush=True)
    print(f'cache_copy {time.strftime("%F %T")} copied={n} same={same} {by/1e9:.2f} GB errors={errors} dst_newer={newer} paused={paused}s in {time.monotonic()-t0:.0f}s')
    return 1 if errors else 0


if __name__ == '__main__': sys.exit(main())
