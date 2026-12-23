#!/usr/bin/env python3
"""A split is readable from 00:00 ET on its execution date and not one second before (quantum-navigator 0c52c4ef, 12-23, plan:P20): the engine
applies a day's splits at midnight and asks as of then, so any later known time ("at": "04:00") values a held position at the wrong share
count. Real sources/massive.json, real store_source.answer, a stub vendor. Run: python3 data/registry/tests/test_source_splits_known.py"""
import json, os, sys, tempfile, urllib.parse
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
SRC = os.environ.get('SOURCES_DIR') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'sources')
os.environ['QF_SOURCES'] = SRC
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))
from qfdata.asof import store_source as V
ROWS = [{'id': 'a', 'ticker': 'NVDA', 'execution_date': '2024-06-10', 'split_from': 1, 'split_to': 10},
        {'id': 'b', 'ticker': 'NVDA', 'execution_date': '2024-12-09', 'split_from': 1, 'split_to': 2}]   # EDT and EST
IGNORE = [False]


def vendor(url, headers, timeout, data=None):
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query)); hi = q.get('execution_date.lte', '9999')
    return json.dumps({'status': 'OK', 'results': [r for r in ROWS if IGNORE[0] or r['execution_date'] <= hi]}).encode()


V._open = vendor; V._secrets = lambda d: d
ET = ZoneInfo('America/New_York'); ns = lambda t: int(t.timestamp()) * 10**9; bad = 0
for path in ('/v3/reference/splits', '/stocks/v1/splits'):
    for ignore in (False, True):   # True: a vendor that ignores the bound, so the row's own known time decides
        IGNORE[0] = ignore
        for r in ROWS:
            mid = datetime.fromisoformat(r['execution_date']).replace(tzinfo=ET)
            for t, want in ((mid, True), (mid - timedelta(seconds=1), False)):
                tab, m = V.answer({'source': 'massive', 'path': path, 'params': {'ticker': 'NVDA'}, 'as_of_ns': ns(t)})
                got = any(x.get('id') == r['id'] for x in tab.to_pylist()); ok = got == want and not m['refused']; bad += not ok
                print('PASS' if ok else 'FAIL', path, 'vendor ignores bound' if ignore else 'bound sent', t.isoformat(), 'shown' if got else 'hidden', m['refused'] or '')
sys.exit(bad > 0)
