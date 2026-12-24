"""Fill the tape cache with per-ticker files beside a running publisher, which then finds them (same name and size = a hit in store_tape.cached) and queues no copy.
usage: prefill.py <cache dir> <tickers.json> <day,day,...> [--mbps=60] [--threads=16] [--floor-gb=15] [--crypto=1]  (crypto: also the day's whole-market crypto trades file)
Each file is written as .<hex>.partial and renamed, as the publisher does. Never deletes a cached file. Stops when the disk would fall under the floor."""
import json, os, sys, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
a = [x for x in sys.argv[1:] if not x.startswith('--')]; o = dict(x[2:].split('=') for x in sys.argv[1:] if x.startswith('--'))
C, tk, days = a[0], json.load(open(a[1])), a[2].split(','); RATE = float(o.get('mbps', 60)) * 1e6; FLOOR = float(o.get('floor-gb', 15)) * 1e9; N = int(o.get('threads', 16))
Z = '/mnt/nas/data/quantum/zticker/us_stocks_sip'; Y = '/mnt/nas/data/quantum/replay/ts-sorted/global_crypto/trades_v1'; lk = threading.Lock(); b = [RATE, time.monotonic()]; stop = threading.Event(); n = dict(copied=0, had=0, absent=0, failed=0, bytes=0)

def take(k):
    with lk:
        t = time.monotonic(); b[0] = min(RATE, b[0] + (t - b[1]) * RATE) - k; b[1] = t; w = -b[0] / RATE if b[0] < 0 else 0
    if w: time.sleep(w)

def count(k, by=0):
    with lk: n[k] += 1; n['bytes'] += by

def one(p, d):
    if stop.is_set(): return
    dst = os.path.join(C, d, p[1:].replace('/', '__')); tmp = f'{dst}.{uuid.uuid4().hex[:8]}.partial'
    try: s = os.path.getsize(p)
    except FileNotFoundError: return count('absent')
    try:
        try:
            if os.path.getsize(dst) == s: return count('had')
        except FileNotFoundError: pass
        v = os.statvfs(C)
        if v.f_bavail * v.f_frsize - s < FLOOR:   # every file, not only between days (12-23: whole-day requests ran beside a fill, 45 sessions evicted)
            if not stop.is_set(): stop.set(); print(f'STOP in {d}: free space at the floor', flush=True)
            return
        take(s)
        with open(p, 'rb') as f: x = f.read()
        if len(x) != s: raise OSError(f'read {len(x)} of {s}')
        with open(tmp, 'wb') as f: f.write(x)
        os.replace(tmp, dst); count('copied', s)
    except OSError as e:
        count('failed'); print('FAILED', p, e, flush=True)
        try: os.unlink(tmp)
        except OSError: pass

for d in days:
    if stop.is_set(): break
    v = os.statvfs(C); free = v.f_bavail * v.f_frsize
    if free < FLOOR + float(o.get('day-gb', 4)) * 1e9: print(f'STOP before {d}: {free/1e9:.0f} GB free, floor {FLOOR/1e9:.0f}', flush=True); break
    os.makedirs(os.path.join(C, d), exist_ok=True); t0 = time.monotonic()
    with ThreadPoolExecutor(N) as ex: list(ex.map(lambda p: one(p, d), [f'{Z}/{k}/ticker={t}/year_month={d[:7]}/{d}.parquet' for t in tk for k in ('trades_v1', 'quotes_v1')] + ([f'{Y}/{d[:4]}/{d[5:7]}/{d[8:]}.parquet'] if 'crypto' in o else [])))
    print(d, dict(n), f'{time.monotonic()-t0:.0f}s', f'free {free/1e9:.0f} GB', flush=True)
print('DONE', n, flush=True); sys.exit(1 if n['failed'] else 0)
