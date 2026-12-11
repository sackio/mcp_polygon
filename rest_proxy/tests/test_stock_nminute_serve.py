#!/usr/bin/env python3
"""range/<n>/minute|hour through stock_aggs.serve() (massive 12-11, quantum-navigator 21:28Z relaying Ben: qe time bars of any interval).
Asserts every 5-minute and 1-hour bar is visible at its END + 60 s <= clock (never forming), a 5-minute bar equals the rollup of its
5 one-minute bars (o first, c last, h max, l min), and an interval that does not divide a day is refused 404. Exit 0 = pass."""
import datetime as dt, os, sys, types
from zoneinfo import ZoneInfo
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import stock_aggs as S
ET = ZoneInfo('America/New_York')
clock = int(dt.datetime(2026, 11, 17, 10, 7, 30, tzinfo=ET).timestamp() * 1e9)
def get(p):
    st, b, _ = S.serve(types.SimpleNamespace(path=p, clock_ns=clock, run='test'), 'adjusted=false')
    return st, (b.get('results', []) if isinstance(b, dict) else [])
_, m1 = get('/v2/aggs/ticker/AAPL/range/1/minute/2026-11-17/2026-11-17')
s5, m5 = get('/v2/aggs/ticker/AAPL/range/5/minute/2026-11-17/2026-11-17')
sh, h1 = get('/v2/aggs/ticker/AAPL/range/1/hour/2026-11-16/2026-11-17')
s7, _ = get('/v2/aggs/ticker/AAPL/range/7/minute/2026-11-17/2026-11-17')
k = m5[-1]['t'] if m5 else None
mins = [b for b in m1 if k is not None and k <= b['t'] < k + 300000]
checks = [('5m status 200, bars', s5 == 200 and len(m5) > 0), ('1h status 200, bars', sh == 200 and len(h1) > 0),
          ('5m visible end+60s', all(b['t'] * 10**6 + 360 * 10**9 <= clock for b in m5)),
          ('1h visible end+60s', all(b['t'] * 10**6 + 3660 * 10**9 <= clock for b in h1)),
          ('5m == rollup of its minutes', len(mins) == 5 and m5[-1]['o'] == mins[0]['o'] and m5[-1]['c'] == mins[-1]['c']
           and m5[-1]['h'] == max(b['h'] for b in mins) and m5[-1]['l'] == min(b['l'] for b in mins)),
          ('7m refused 404', s7 == 404)]
bad = 0
for n, ok in checks:
    bad += not ok; print('PASS' if ok else 'FAIL', n)
sys.exit(1 if bad else 0)
