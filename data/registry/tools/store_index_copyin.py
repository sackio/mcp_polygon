"""Init container of store-data: copy the prebuilt read indexes that still match the store's files into the pod's /tmp (RAM), so the
new code starts with them (quantum-navigator f63bd9f7, plan:P20). An index whose store files or registry entry changed since is left
out: the pod builds it on the first keyed read. Never fails the pod: without a copy the pod only builds more itself.
usage (env and mounts of the store container, code = the new version): store_index_copyin.py <prebuilt dir> [<index dir>]"""
import os, shutil, sys, time
from concurrent.futures import ThreadPoolExecutor


def fresh(name):
    """Open what generation() stats: the hosts cache NFS file times for 10 min, and an open rereads them (listing does it for a folder)."""
    from qfdata.asof import store_door as D
    os.listdir(D._store_dir(name))
    for f in ('versions.parquet', 'builds.jsonl', 'frontier.json'):
        try: open(os.path.join(D._store_dir(name), f), 'rb').close()
        except FileNotFoundError: pass


def pin_to_free_node(need_mb):
    """RAM files land on the memory node of the CPU that writes them: run the copy on the node with the most free memory. On server1 the
    9 GB index sat on node 0 next to the live feed and took it under cluster's 4 GiB floor (2026-12-24) while nodes 2 and 3 were empty."""
    root = '/sys/devices/system/node'; free = []; me = os.sched_getaffinity(0)
    for n in os.listdir(root):
        if not n[4:].isdigit() or not n.startswith('node'): continue
        cpus = set()
        for r in open(f'{root}/{n}/cpulist').read().strip().split(','):
            if r: a, _, b = r.partition('-'); cpus |= set(range(int(a), int(b or a) + 1))
        kb = next(int(x.split()[3]) for x in open(f'{root}/{n}/meminfo') if 'MemFree:' in x)
        if cpus & me: free.append((kb >> 10, n, cpus & me))
    mb, n, cpus = max(free, key=lambda x: x[0])
    if len(free) < 2 or mb < need_mb + 2048: print(f'NOT PINNED: {n} has the most free memory, {mb} MB', flush=True); return
    os.sched_setaffinity(0, cpus); print(f'PINNED to {n}, {mb} MB free', flush=True)


def main(src, dst=None):
    from qfdata.asof import store_index as SI
    dst = dst or SI.DIR; os.makedirs(dst, exist_ok=True); todo = []; mb = 0; t0 = time.time()
    for x in sorted(os.scandir(src), key=lambda x: x.name):
        if '@' not in x.name or '.tmp' in x.name or not x.is_dir(): continue
        name = x.name.split('@')[0]
        try: fresh(name); cur = os.path.basename(SI._path(name, SI.generation(name)))
        except Exception as e: print('SKIP', x.name, f'{type(e).__name__}: {e}', flush=True); continue   # noqa: BLE001 -- the pod builds it
        if cur != x.name: print('STALE', x.name, 'now', cur, flush=True); continue
        size = sum(f.stat().st_size for f in os.scandir(x.path))
        if mb + (size >> 20) > SI.MAX_MB: print('NO ROOM', x.name, flush=True); continue
        mb += size >> 20; todo.append((x.name, x.path, size))

    def one(a):
        n, p, size = a; tmp = f'{dst}/{n}.tmp{os.getpid()}'
        try:
            shutil.copytree(p, tmp)
            if sum(f.stat().st_size for f in os.scandir(tmp)) != size: raise OSError('size differs after the copy')
            os.rename(tmp, f'{dst}/{n}'); print('COPIED', n, size >> 20, 'MB', flush=True)
        except Exception as e:   # noqa: BLE001
            shutil.rmtree(tmp, ignore_errors=True); print('FAILED', n, f'{type(e).__name__}: {e}', flush=True)
    try: pin_to_free_node(mb)
    except Exception as e: print('NOT PINNED', f'{type(e).__name__}: {e}', flush=True)   # noqa: BLE001 -- only placement, the copy still runs
    with ThreadPoolExecutor(4) as ex: list(ex.map(one, todo))
    print(f'{len(todo)} indexes, {mb} MB, {time.time()-t0:.0f} s', flush=True)


if __name__ == '__main__':
    try: main(*sys.argv[1:])
    except Exception as e: print('COPY-IN FAILED, the pod will build its indexes:', f'{type(e).__name__}: {e}', flush=True)   # noqa: BLE001
