"""Move files that live in RAM (tmpfs) from one memory node to another while other processes keep them mapped, no restart.
It maps the files itself, 64 MB at a time, and asks the kernel to migrate its own pages; as root that also moves pages other processes
share. It never writes a file and never targets another process. Needs x86_64 Linux and root.
usage: numa_move.py <dir> <from node> <to node> [go]     without `go` it only reports. plan:P20"""
import ctypes, mmap, os, sys, time
STEP = 64 << 20


def free_gb(n):
    m = {x.split()[2]: int(x.split()[3]) for x in open(f'/sys/devices/system/node/node{n}/meminfo')}
    return (m['MemFree:'] + m['FilePages:'] - m['Shmem:']) / 1048576


def pages_on(path, n):
    """pages of this process's mapping of path on node n"""
    return sum(int(x.split('=')[1]) for l in open('/proc/self/numa_maps') if 'file=' in l and os.path.basename(path) in l
               for x in l.split() if x.startswith(f'N{n}='))


def main(root, src, dst, go=''):
    src, dst = int(src), int(dst); libc = ctypes.CDLL(None, use_errno=True)
    files = [p for d, _, fs in os.walk(root) for p in (os.path.join(d, f) for f in fs) if os.path.isfile(p) and os.path.getsize(p)]
    size = sum(map(os.path.getsize, files)); before = after = 0; worst = 0; t0 = time.time()
    print(f'{len(files)} files, {size/2**30:.2f} GiB; free: node{src} {free_gb(src):.1f}, node{dst} {free_gb(dst):.1f} GiB', flush=True)
    if not files: sys.exit('REFUSED: no files')
    if go == 'go' and free_gb(dst) < size / 2**30 + 4: sys.exit(f'REFUSED: node{dst} lacks room')
    s, d = ctypes.c_ulong(1 << src), ctypes.c_ulong(1 << dst)
    for p in files:
        n = os.path.getsize(p)
        with open(p, 'rb') as f:
            for off in range(0, n, STEP):
                m = mmap.mmap(f.fileno(), min(STEP, n - off), prot=mmap.PROT_READ, offset=off)
                for i in range(0, len(m), 4096): m[i]
                b = pages_on(p, src); before += b
                if go == 'go' and b:
                    t = time.time(); r = libc.syscall(256, os.getpid(), ctypes.c_ulong(65), ctypes.byref(s), ctypes.byref(d))
                    if r < 0: sys.exit(f'FAILED: {os.strerror(ctypes.get_errno())}')
                    worst = max(worst, time.time() - t); b = pages_on(p, src); time.sleep(.05)
                after += b; m.close()
    k = 4096 / 2**30
    print(f'node{src} held {before*k:.2f} GiB of them, now {after*k:.2f}; {time.time()-t0:.0f} s, longest step {worst*1000:.0f} ms; '
          f'free: node{src} {free_gb(src):.1f}, node{dst} {free_gb(dst):.1f} GiB', flush=True)


if __name__ == '__main__': main(*sys.argv[1:])
