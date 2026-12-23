#!/usr/bin/env python3
"""When a row of source massive becomes readable: real sources/massive.json, real store_source.answer, a stub vendor. Each case: shown at its
time, hidden one second before, with the vendor honoring the bound we send and with it ignoring the bound. plan:P20 12-23:
splits   00:00 ET on the execution date (quantum-navigator 0c52c4ef: the engine applies splits at midnight; 04:00 is wrong)
grouped  the day's bars at 17:17 ET, 24:00 UTC + 60 s for forex/crypto (quantum-data a926b33c: `t` is not the time the bar is final)
ipos     09:30 ET on the listing date (the row is the latest state: RDDT's final price showed 19 days early)
Run: python3 data/registry/tests/test_source_known_times.py"""
import json, os, sys, urllib.parse
from datetime import datetime, timedelta
SRC = os.environ.get('SOURCES_DIR') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'sources')
os.environ['QF_SOURCES'] = SRC
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))
from qfdata.asof import store_source as V
sp = lambda d: {'id': d, 'ticker': 'NVDA', 'execution_date': d, 'split_from': 1, 'split_to': 10}
G = '/v2/aggs/grouped/locale/'; IPO = {'ticker': 'RDDT', 'announced_date': '2024-02-22', 'listing_date': '2024-03-21', 'final_issue_price': 34}
CASES = [(p, {}, sp(d), 'execution_date', t) for p in ('/v3/reference/splits', '/stocks/v1/splits')
         for d, t in (('2024-06-10', '2024-06-10T00:00:00-04:00'), ('2024-12-09', '2024-12-09T00:00:00-05:00'))] + [
    (G + 'us/market/stocks/2026-12-01', {'adjusted': 'false'}, {'T': 'AAPL', 'c': 1, 't': 1796158800000}, None, '2026-12-01T17:17:00-05:00'),
    (G + 'us/market/stocks/2026-12-01', {'adjusted': 'false', 'unit': 'second', 'n': '1', 'date': '2020-01-01'}, {'T': 'AAPL', 'c': 1, 't': 1796158800000}, None, '2026-12-01T17:17:00-05:00'),
    (G + 'global/market/crypto/2026-12-01', {}, {'T': 'X:BTCUSD', 'c': 1, 't': 1796169599999}, None, '2026-12-02T00:01:00+00:00'),
    (G + 'us/market/otc/2026-12-01', {}, {'T': 'ABCD', 'c': 1, 't': 1796158800000}, None, '2026-12-02T00:01:00-05:00'),
    ('/vX/reference/ipos', {}, IPO, 'listing_date', '2024-03-21T09:30:00-04:00'),
    ('/vX/reference/ipos', {'ticker': 'RDDT'}, dict(IPO, listing_date='2024-12-09'), 'listing_date', '2024-12-09T09:30:00-05:00')]
NOW = {}


def vendor(url, headers, timeout, data=None):
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query)); r, col = NOW['row'], NOW['col']
    return json.dumps({'status': 'OK', 'results': [r] if NOW['ignore'] or not col or r[col] <= q.get(col + '.lte', '9999') else []}).encode()


V._open = vendor; V._secrets = lambda d: d
ns = lambda t: int(t.timestamp()) * 10**9; bad = 0
for path, params, row, col, at in CASES:
    for ignore in (False, True):
        NOW.update(row=row, col=col, ignore=ignore); at_t = datetime.fromisoformat(at)
        for t, want in ((at_t, True), (at_t - timedelta(seconds=1), False)):
            tab, m = V.answer({'source': 'massive', 'path': path, 'params': params, 'as_of_ns': ns(t)})
            ok = (tab.num_rows == 1) == want and not m['refused']; bad += not ok
            print('PASS' if ok else 'FAIL', path, params or '', 'vendor ignores bound' if ignore else 'bound sent', t.isoformat(), tab.num_rows, m['refused'] or '')
sys.exit(bad > 0)
