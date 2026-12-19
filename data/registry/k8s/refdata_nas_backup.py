#!/usr/bin/env python3
"""refdata_nas_backup: hourly one-way copy of refdata files changed on fast6c (the live copy from 2026-12-19) to the NAS copy at
/mnt/nas/data/code/forks/mcp_polygon/data/refdata, the backup and the path of readers not yet moved. system's conditions
(12-19 ea4e326e): changed files only, the list built on fast6c (no tree compare on the NAS), <=10 MB/s, no deletes, never
_snapshots, temp + rename, one run at a time, timeout under the hour, skipped when more than 60 nfsd threads wait on the NAS
(the hourly run looks again every minute for 25 min before it skips; the bridge run does not wait).
A file whose NAS copy is NEWER is not overwritten: it is printed as CONFLICT (a writer that still writes the NAS).
FIRST: 10 files tradedesk's unmoved jobs still read on the NAS (12-19 8d334e0f, until its batches 3 and 4 move). Every run copies them
first and looks at them again between files; CronJob massive/massive-refdata-nas-bridge runs the same script with RB_ONLY_FIRST=1
(only those files) several times an hour. Same lock, rate cap and nfsd limit, so the two never write together.
Runs as CronJob massive/massive-refdata-nas-backup. State (what was copied last, by mtime+size) is on fast6c. plan:P20"""
import fcntl, json, os, shutil, sys, time
SRC = os.environ.get('RB_SRC', '/fast6c'); DST = os.environ.get('RB_DST', '/nas'); RATE = float(os.environ.get('RB_MB_S', '10')) * 1e6
LIMIT_S = float(os.environ.get('RB_LIMIT_S', '3000')); MAX_WAITING = int(os.environ.get('RB_MAX_WAITING', '60'))
SKIP = {'_snapshots', '_registry', '_nas_backup', 'lost+found'}; TMP = ('.part', '.tmp', '.partial')
FIRST = [f + '.parquet' for f in ('sec_filing_events_v2', 'sec_8k_item101_v2', 'sec_8k_live_v1', 'federal_register_docs', 'benzinga_news_headlines_v2',
         'dividends_all', 'ibkr_shortable_vintages', 'sec_insider_nonderiv', 'sec_13d_filings', 'stock_splits_calendar_v1')]
ONLY = os.environ.get('RB_ONLY_FIRST') == '1'
WAIT_S = float(os.environ.get('RB_WAIT_S', '0' if ONLY else '1500')); POLL_S = float(os.environ.get('RB_POLL_S', '60'))   # 12-19: the 11:25 run met one reading of 70 and lost the hour


def waiting():
    """nfsd threads waiting on the NAS, from the line system's server4 job writes (nas-top), or None: missing or over 15 min old."""
    import re
    p = os.environ.get('RB_WAITING_FILE', os.path.join(SRC, '_nas_backup', 'nfsd_waiting.txt'))
    try: return int(re.search(r'nfsd waiting: *(\d+)', open(p).read()).group(1)) if time.time() - os.stat(p).st_mtime < 900 else None
    except (OSError, AttributeError): return None


def files():
    for root, ds, fs in os.walk(SRC):
        if root == SRC: ds[:] = [d for d in ds if d not in SKIP]
        for f in fs:
            if not f.endswith(TMP) and '.tmp' not in f: yield os.path.relpath(os.path.join(root, f), SRC)


def main():
    sd = os.path.join(SRC, '_nas_backup'); os.makedirs(sd, exist_ok=True)
    lock = open(os.path.join(sd, 'lock'), 'w')
    try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError: print('refdata_nas_backup: another run holds the lock, skipped'); return 0
    t0 = time.monotonic(); w = waiting()
    while (w is None or w > MAX_WAITING) and time.monotonic() - t0 < WAIT_S: time.sleep(POLL_S); w = waiting()   # busy: look again each minute; the wait counts toward LIMIT_S
    if w is None or w > MAX_WAITING: print(f'refdata_nas_backup: SKIPPED, nfsd waiting {w} (limit {MAX_WAITING}; None = no number from the last 15 min)'); return 0
    if not os.path.isdir(os.path.join(DST, '_snapshots')): sys.exit(f'refdata_nas_backup: {DST} has no _snapshots: the NAS is not mounted there')
    sf = os.path.join(sd, 'state.json'); st = json.load(open(sf)) if os.path.exists(sf) else {}
    due = time.monotonic(); n = by = conflicts = errors = 0; left = []
    todo = []
    def changed(rel):
        try: s = os.stat(os.path.join(SRC, rel))
        except FileNotFoundError: return None
        return s if st.get(rel) != [s.st_mtime_ns, s.st_size] else None
    for rel in FIRST if ONLY else files():
        if (s := changed(rel)): todo.append((rel == '_day_aggs_final_through.json', s.st_size, rel))   # the marker goes last
    def save():
        t = sf + '.tmp'; json.dump(st, open(t, 'w')); os.replace(t, sf)
    bad = set()   # conflicts and errors: one try per run
    def copy(rel):
        nonlocal n, by, due, conflicts, errors
        if time.monotonic() - t0 > LIMIT_S: left.append(rel); return
        a, b = os.path.join(SRC, rel), os.path.join(DST, rel)
        try:
            s = os.stat(a); key = [s.st_mtime_ns, s.st_size]
            try: d = os.stat(b)
            except FileNotFoundError: d = None
            if d and d.st_size == s.st_size and int(d.st_mtime) == int(s.st_mtime): st[rel] = key; return
            if d and int(d.st_mtime) > int(s.st_mtime): conflicts += 1; bad.add(rel); print('CONFLICT NAS newer, kept:', rel, flush=True); return
            os.makedirs(os.path.dirname(b), exist_ok=True); tmp = b + '.part'; k = 0
            with open(a, 'rb') as fi, open(tmp, 'wb') as fo:
                while (c := fi.read(4 << 20)):
                    fo.write(c); k += len(c); by += len(c); now = time.monotonic(); due = max(due, now) + len(c) / RATE   # idle time earns no credit (12-19: a cap counted from t0 ran at 31 MB/s after a long listing)
                    time.sleep(due - now)
            e = os.stat(a)
            if [e.st_mtime_ns, e.st_size] != key or k != s.st_size: os.remove(tmp); left.append(rel); return   # rewritten while read
            os.utime(tmp, ns=(s.st_atime_ns, s.st_mtime_ns)); os.chmod(tmp, s.st_mode & 0o777); os.replace(tmp, b); st[rel] = key; n += 1
            if n % 200 == 0: save()
        except OSError as x: errors += 1; bad.add(rel); print('ERR', rel, x, flush=True)
    def first():
        for x in FIRST:
            if x not in left and x not in bad and changed(x): copy(x)
    first()
    for _, _, rel in sorted(todo):
        if rel in FIRST: continue
        first()   # one rebuilt while this run was going
        copy(rel)
    save()
    print(f'refdata_nas_backup {time.strftime("%F %T")} changed={len(todo)} copied={n} {by/1e9:.2f} GB conflicts={conflicts} errors={errors} left={len(left)} in {time.monotonic()-t0:.0f}s nfsd_waiting={w}', flush=True)
    return 1 if errors or conflicts else 0


if __name__ == '__main__': sys.exit(main())
