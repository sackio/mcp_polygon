#!/usr/bin/env python3
"""stock_day_aggs_unadj as-of volume (quantum-reviewer f7776d4, quantum-navigator 11-30 test spec at 18:00 on the next session).
Pre-11-14 rows: v/transactions visible from the next XNYS session after D at 18:00 ET; prices ride the row's visible_utc.
  replay at D 15:00 -> no D row; D-1 v NaN (its release is D 18:00); D-2 v real
  replay at D 18:01 -> D-1 v real
  Fri 2026-09-04 (Labor Day 09-07): v NaN at 09-07 18:01, real at 09-08 18:01
  live (asof 11-30 08:30) -> no pre-11-14 v null
Usage: test_unsafe_release.py [REGISTRY_DIR]  (exit 0 = pass; run against a dir whose visible.py lacks the rule = RED control)"""
import os, sys
REG = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REG)
import load as L
TK = ['A', 'AAPL', 'SPY']
def rows(asof, lo, hi):
    d = L.load('stock_day_aggs_unadj', cols=['ticker', 'date', 'c', 'v', 'transactions'],
               filters=[('ticker', 'in', TK), ('date', '>=', lo), ('date', '<=', hi)], asof=asof)
    d['date'] = d.date.astype(str).str[:10]; return d
def vnull(d, day): x = d[d.date == day]; return len(x), (x.v.isna().mean() if len(x) else None), (x.c.isna().mean() if len(x) else None)
checks = []
a = rows('2026-11-05 15:00', '2026-11-02', '2026-11-05')
checks += [('D row absent at D 15:00', vnull(a, '2026-11-05')[0] == 0),
           ('D-1 v NaN at D 15:00', vnull(a, '2026-11-04')[0] == 3 and vnull(a, '2026-11-04')[1] == 1.0),
           ('D-1 close present at D 15:00', vnull(a, '2026-11-04')[2] == 0.0),
           ('D-2 v real at D 15:00', vnull(a, '2026-11-03')[0] == 3 and vnull(a, '2026-11-03')[1] == 0.0)]
b = rows('2026-11-05 18:01', '2026-11-02', '2026-11-05')
checks += [('D-1 v real at D 18:01', vnull(b, '2026-11-04')[1] == 0.0)]
c = rows('2026-09-07 18:01', '2026-09-01', '2026-09-08'); d = rows('2026-09-08 18:01', '2026-09-01', '2026-09-08')
checks += [('Fri 09-04 v NaN on Labor Day 18:01', vnull(c, '2026-09-04')[1] == 1.0),
           ('Fri 09-04 v real Tue 09-08 18:01', vnull(d, '2026-09-04')[1] == 0.0)]
e = rows('2026-11-30 08:30', '2026-06-01', '2026-11-13')
checks += [('live: no pre-11-14 v null', len(e) > 300 and e.v.isna().sum() == 0 and e.transactions.isna().sum() == 0)]
bad = 0
for n, ok in checks:
    bad += not ok; print('PASS' if ok else 'FAIL', n)
sys.exit(1 if bad else 0)
