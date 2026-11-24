#!/usr/bin/env python3
"""peak_wrap: run a command and print the container's true memory peak at exit.
PEAK_RSS_MB = largest single descendant process (RUSAGE_CHILDREN ru_maxrss): NOT the sum of parallel workers.
CGROUP_ANON_PEAK_MB = max over 0.5 s samples of the container cgroup's anon memory (memory.stat), page cache excluded:
the figure a memory limit must cover. (kernel 5.15 on server3 has no memory.peak, hence sampling; can miss a <0.5 s spike.)
Usage: peak_wrap.py <cmd> [args...]"""
import resource, subprocess, sys, threading, time
m = [0]
def s():
    while True:
        try:
            for l in open('/sys/fs/cgroup/memory.stat'):
                if l.startswith('anon '): m[0] = max(m[0], int(l.split()[1])); break
        except Exception: pass
        time.sleep(0.5)
threading.Thread(target=s, daemon=True).start()
r = subprocess.call(sys.argv[1:])
print('PEAK_RSS_MB', resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss // 1024, 'CGROUP_ANON_PEAK_MB', m[0] >> 20, flush=True)
sys.exit(r)
