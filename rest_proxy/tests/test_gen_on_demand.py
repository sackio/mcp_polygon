#!/usr/bin/env python3
"""A cold door seeds only the newest GENS_KEEP gens (fast), and a run pinned to an older gen in gens/ gets that gen, never the
current one (409). RED before the fix: every gens/ change parsed all ~280 files under _GLOCK (85-133 s stalls) and evicted the
older gens, so qe-obs-a pinned to f0eb20a4 got 409 generation (12-12 03:04Z). Usage: python3 tests/test_gen_on_demand.py <old gen>"""
import os, sys, time, threading
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import replay as R
old = sys.argv[1]
R._GENS.clear(); R._GSEEN['dir_m'] = None; R._REG.update(m=None, gen=None, pit={})
t0 = time.time(); cur, _ = R.registry_for(None); dt = time.time() - t0
print('cold seed', round(dt, 2), 's, held', len(R._GENS), 'current', cur[:12])
ok = dt < 10 and len(R._GENS) <= R.GENS_KEEP
bad = []
def ask():
    g, _ = R.registry_for(old)
    if g != old: bad.append(g)
ts = [threading.Thread(target=ask) for _ in range(16)]; [t.start() for t in ts]; [t.join() for t in ts]
print('old gen', old[:12], 'wrong', len(bad), 'held', len(R._GENS))
g, _ = R.registry_for('0' * 64)
print('unknown gen ->', g[:12], '(current, so admit answers 409)')
ok = ok and not bad and g == cur
print('PASS' if ok else 'FAIL'); sys.exit(0 if ok else 1)
