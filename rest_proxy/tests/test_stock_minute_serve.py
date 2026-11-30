#!/usr/bin/env python3
"""End to end through stock_aggs.serve(): range/1/minute across the old 11-13/11-14 lane boundary is served from vendor-final
bars (thread-alpaca-1 q6x; quantum-reviewer 5b5b5f65). Asserts status 200, header == HDR_MIN, no bar visible after clock - 120 s,
v/vw/n null on every bar. RED on mcp_polygon@e980640 (UnboundLocalError 'hdr') and on 11-29 HEAD (451 no_pit_from / 400 lane_boundary).
Usage: python3 rest_proxy/tests/test_stock_minute_serve.py   (exit 0 = pass)"""
import datetime as dt, os, sys, types
from zoneinfo import ZoneInfo
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import stock_aggs as S
ET = ZoneInfo('America/New_York')
clock = int(dt.datetime(2026, 11, 17, 10, 0, tzinfo=ET).timestamp() * 1e9)
r = types.SimpleNamespace(path='/v2/aggs/ticker/AAPL/range/1/minute/2026-11-13/2026-11-17', clock_ns=clock, run='test')
bad = 0
try:
    st, body, hdr = S.serve(r, 'adjusted=false')
except Exception as x:
    print('FAIL serve raised', type(x).__name__, x); sys.exit(1)
res = body.get('results', []) if isinstance(body, dict) else []
days = sorted({dt.datetime.fromtimestamp(b['t'] / 1000, ET).date().isoformat() for b in res})
checks = [('status 200', st == 200), ('header == HDR_MIN', hdr == S.HDR_MIN), ('bars served', len(res) > 0),
          ('sessions 11-13,11-16,11-17', days == ['2026-11-13', '2026-11-16', '2026-11-17']),
          ('no bar after clock-120s', all(b['t'] * 10 ** 6 + 120 * 10 ** 9 <= clock for b in res)),
          ('v,vw,n null', all(b['v'] is None and b['vw'] is None and b['n'] is None for b in res))]
for n, ok in checks:
    bad += not ok; print('PASS' if ok else 'FAIL', n)
print('bars', len(res), 'status', st)
sys.exit(1 if bad else 0)
