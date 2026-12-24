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
    with ThreadPoolExecutor(4) as ex: list(ex.map(one, todo))
    print(f'{len(todo)} indexes, {mb} MB, {time.time()-t0:.0f} s', flush=True)


if __name__ == '__main__':
    try: main(*sys.argv[1:])
    except Exception as e: print('COPY-IN FAILED, the pod will build its indexes:', f'{type(e).__name__}: {e}', flush=True)   # noqa: BLE001
