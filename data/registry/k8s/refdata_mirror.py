#!/usr/bin/env python3
"""refdata_mirror: one-way copy of data/refdata (NAS) -> /mnt/server4_store/zquantum/refdata/massive (server4 db/store raidz2),
so readers stay off the NAS (Ben #quantum-navigator 11-09 12:45; quantum-data seeded the target 11-09 16:06-17:12 ET).
Builders still WRITE the NAS; this copies new/changed files (size or mtime differs) via .part + rename, throttled to
MB_S MB/s, one stream. Skips top-level names starting with '_' (build scratch/shards) and *.part/*.tmp. Never deletes.
Runs hourly from the massive-loop pod (jobs.tsv row refdata-mirror), which mounts the target by NFS at the same path."""
import os, sys, time, shutil
SRC = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
DST = os.environ.get('REFDATA_MIRROR', '/mnt/server4_store/zquantum/refdata/massive')
MB_S = float(os.environ.get('MIRROR_MB_S', '18'))
if not os.path.isdir(DST + '/') or not os.listdir(DST):
    sys.exit(f'refdata_mirror: target {DST} missing or empty (mount?)')
def todo():
    for e in os.scandir(SRC):
        if e.name.startswith('_'): continue
        if e.is_dir(follow_symlinks=False):
            for root, ds, fs in os.walk(e.path):
                ds[:] = [d for d in ds if not d.startswith('_')]
                for f in fs: yield os.path.join(root, f)
        elif e.is_file(follow_symlinks=False): yield e.path
def copy(s, d):
    os.makedirs(os.path.dirname(d), exist_ok=True); t = d + '.part'; t0 = time.time(); n = 0
    with open(s, 'rb') as a, open(t, 'wb') as b:
        while (c := a.read(8 << 20)):
            b.write(c); n += len(c); lag = n / (MB_S * 1e6) - (time.time() - t0)
            if lag > 0: time.sleep(lag)
    shutil.copystat(s, t); os.replace(t, d); return n
t0 = time.time(); k = by = 0
for s in todo():
    if s.endswith(('.part', '.tmp')): continue
    d = DST + s[len(SRC):]
    try:
        a = os.stat(s)
        try: b = os.stat(d)
        except FileNotFoundError: b = None
        if b and b.st_size == a.st_size and int(b.st_mtime) >= int(a.st_mtime): continue
        by += copy(s, d); k += 1
    except (FileNotFoundError, PermissionError) as x:   # file replaced mid-scan / unreadable: next run picks it up
        print('skip', s, type(x).__name__, flush=True)
print(f'refdata_mirror {time.strftime("%F %T")} copied {k} files {by/1e9:.2f} GB in {time.time()-t0:.0f}s', flush=True)
