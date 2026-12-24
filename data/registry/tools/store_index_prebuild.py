"""Build the store's read indexes for a code version before the store switches to it, off the live pod (quantum-navigator e6ba1634, plan:P20).
An index directory is named by hash(FORMAT, registry entry, mtime/size/inode of the store's files), so one built here is the one the new pod
looks for as long as neither the entry nor the files change; one that changed is rebuilt by the pod itself, as always.
usage (PYTHONPATH = the NEW code's pipeline): store_index_prebuild.py <out dir> <store:key> ...    exit 1 if any store was not built"""
import os, resource, sys, time
from concurrent.futures import ProcessPoolExecutor
OUT = sys.argv[1]; WANT = [a.split(':') for a in sys.argv[2:]]


def one(a):
    from qfdata.asof import store_index as SI
    name, key = a; SI.DIR = OUT; SI.MAX_MB = 1 << 20; t = time.time()   # no sweep here: the pod keeps to its own bound
    gen = SI.generation(name); p = SI._path(name, gen)
    if not os.path.exists(f'{p}/key-{key}.arrow'): SI._build(name, gen, key)
    ok = os.path.exists(f'{p}/key-{key}.arrow') and SI.generation(name) == gen
    return name, key, ok, os.path.basename(p), sum(x.stat().st_size for x in os.scandir(p)) >> 20 if ok else 0, round(time.time() - t, 1), SI.FORMAT, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss >> 10   # name, key, ok, dir, MB, seconds, FORMAT, peak RSS MB


if __name__ == '__main__':
    os.makedirs(OUT, exist_ok=True); bad = 0; mb = 0
    with ProcessPoolExecutor(int(os.environ.get('PAR', '2'))) as ex:
        for r in ex.map(one, WANT): print('BUILT' if r[2] else 'FAILED', *r, flush=True); bad += not r[2]; mb += r[4]
    print(f'{len(WANT)-bad}/{len(WANT)} built, {mb} MB'); sys.exit(bool(bad))
