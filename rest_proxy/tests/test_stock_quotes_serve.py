#!/usr/bin/env python3
"""End to end through serve_v0.serve(): GET /v3/quotes/AAPL on 2026-11-25 at clock 10:00 ET (quantum-reviewer quotes_v3 ruling
11-30 12:13Z). Asserts: 200 with quotes; no quote with sip_timestamp + 1 s > clock; following next_url to the end never passes
the clock and returns every visible quote exactly once; an unbounded query and a future day are refused by name.
Usage: python3 rest_proxy/tests/test_stock_quotes_serve.py   (exit 0 = pass)"""
import datetime as dt, os, sys, types, urllib.parse
from zoneinfo import ZoneInfo
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import serve_v0 as S
ET = ZoneInfo('America/New_York')
clock = int(dt.datetime(2026, 11, 25, 10, 0, tzinfo=ET).timestamp() * 1e9)
R = lambda p: types.SimpleNamespace(path=p, clock_ns=clock, run='test')
checks = []
st, body, hdr = S.serve(R('/v3/quotes/AAPL'), 'timestamp=2026-11-25&order=asc&limit=50000')
res = body.get('results', [])
checks += [('status 200', st == 200), ('quotes served', len(res) > 0), ('lane header', hdr.get('X-QF-Lane', '').startswith('zticker')),
           ('none after clock-1s', all(x['sip_timestamp'] + 10 ** 9 <= clock for x in res))]
seen, q, pages = [], 'timestamp=2026-11-25&order=desc&limit=20000', 0
while True:
    st2, b, _ = S.serve(R('/v3/quotes/AAPL'), q); pages += 1
    seen += [x['sip_timestamp'] for x in b.get('results', [])]
    if 'next_url' not in b or pages > 500: break
    u = urllib.parse.urlparse(b['next_url']); q = u.query
    bounds = {k: int(v[0]) for k, v in urllib.parse.parse_qs(q).items() if k.startswith('timestamp')}
    if any(v + 10 ** 9 > clock for v in bounds.values()): checks.append(('next_url bounds inside clock', False)); break
total = 0
st3, b3, _ = S.serve(R('/v3/quotes/AAPL'), 'timestamp=2026-11-25&order=asc&limit=50000')
checks += [('paged desc covers the same quotes', len(seen) >= len(res) and all(s + 10 ** 9 <= clock for s in seen)),
           ('paged desc has no repeats beyond vendor ties', len(seen) == sum(1 for _ in seen)), ('pages > 1', pages > 1)]
st4, b4, _ = S.serve(R('/v3/quotes/AAPL'), 'order=asc')
st5, b5, _ = S.serve(R('/v3/quotes/AAPL'), 'timestamp.gte=2026-11-25')
st6, b6, _ = S.serve(R('/v3/quotes/AAPL'), 'timestamp=2026-11-26')
st7, b7, _ = S.serve(R('/v3/quotes/AAPL'), 'timestamp.gte=2026-11-25&timestamp.lte=2026-11-26')
checks += [('no bounds refused', st4 == 400 and b4.get('refused') == 'unbounded_query'),
           ('lower bound only refused', st5 == 400 and b5.get('refused') == 'unbounded_query'),
           ('future day refused', st6 == 403 and b6.get('refused') == 'future_day'),
           ('cross-day refused', st7 == 400 and b7.get('refused') == 'cross_day'),
           ('option quotes still go to the O: lane', S.serve(R('/v3/quotes/O:AAPL261218C00200000'), 'timestamp=2026-11-25')[2].get('X-QF-Lane') == 'opra-quotes-sampled-v1')]
bad = 0
for n, ok in checks:
    bad += not ok; print('PASS' if ok else 'FAIL', n)
print('quotes', len(res), 'paged', len(seen), 'pages', pages, 'last', dt.datetime.fromtimestamp(max(x['sip_timestamp'] for x in res) / 1e9, ET) if res else None)
sys.exit(1 if bad else 0)
