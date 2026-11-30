#!/usr/bin/env python3
"""16 threads on a cold door ask for an older kept gen at once; every one must get that gen, never the current one (which is a 409).
RED before the _GLOCK fix: dir_m was set before the gen files loaded, so a concurrent request saw a half-seeded set (thread-alpaca-1,
11-30 12:36:22Z, run pinned to ac2d6a43). Usage, inside the rest_proxy container: python3 tests/test_gen_seed_race.py <old gen>"""
import os, sys, threading
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import replay as R
old = sys.argv[1]
for trial in range(5):
    R._GENS.clear(); R._GSEEN['dir_m'] = None; R._REG.update(m=None, gen=None, pit={})
    bad = []
    def ask():
        g, _ = R.registry_for(old)
        if g != old: bad.append(g)
    ts = [threading.Thread(target=ask) for _ in range(16)]; [t.start() for t in ts]; [t.join() for t in ts]
    print('trial', trial, 'wrong gen', len(bad), 'held', len(R._GENS))
    if bad: sys.exit(1)
print('PASS'); sys.exit(0)
