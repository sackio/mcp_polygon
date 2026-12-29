#!/usr/bin/env python3
"""Every rule of sources/*.json that cuts a reply by a count (limit_as: the path's own number, a limit, or the source's default), real config, real
store_source.answer, a stub vendor that holds more rows than asked for: exactly that many rows come back, more is false, no next (quantum-navigator
2ff9fbe7, 12-28: nyfed .../last/40.json gave 40 rows with more true and no next, and the engine refused it). A new rule with limit_as needs a case here.
Run: QF_PIPELINE=<pipeline> python3 data/registry/tests/test_source_counts.py   (from outside the registry dir)"""
import glob, json, os, re, sys
from datetime import datetime, timedelta, timezone
SRC = os.environ.get('SOURCES_DIR') or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'sources'); os.environ['QF_SOURCES'] = SRC
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))
from qfdata.asof import store_source as V
AS = datetime(2026, 2, 2, 15, tzinfo=timezone.utc); days = [AS.date() - timedelta(days=k) for k in range(5, 400) if (AS.date() - timedelta(days=k)).weekday() < 5][:60]
ny = {'refRates': [{'effectiveDate': str(d), 'percentRate': 4.3} for d in days]}
fg = {'data': [{'value': '50', 'timestamp': str(int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()))} for d in days]}
bars = {'status': 'OK', 'results': [{'t': int((AS - timedelta(days=2, minutes=30 * k)).timestamp()) * 1000, 'c': 1.0} for k in range(60)]}
R, W = '/v2/aggs/ticker/', '/range/30/minute/2026-01-26/2026-01-31'
CASES = [('nyfed', '/api/rates/secured/sofr/last/40.json', {}, ny, 40), ('nyfed', '/api/rates/unsecured/effr/last/3.json', {}, ny, 3),
         ('nyfed', '/api/rates/secured/sofr/latest.json', {}, ny, 1), ('fear_greed', '/fng/', {}, fg, 1), ('fear_greed', '/fng/', {'limit': '7'}, fg, 7)] + [
         ('massive', R + t + W, {'limit': '5', 'adjusted': 'false', 'sort': 'desc'}, bars, 5) for t in ('AAPL', 'O:AAPL260320C00200000', 'X:BTCUSD')]
seen, bad = set(), 0
for src, path, params, body, n in CASES:
    V._open = lambda url, headers, timeout, data=None: json.dumps(body).encode()
    t, m = V.answer({'source': src, 'path': path, 'params': params, 'as_of_ns': int(AS.timestamp()) * 10**9})
    ok = not m['refused'] and t.num_rows == n and m['more'] is False and 'next' not in m and m.get('cut_to_limit') == n; bad += not ok
    seen.add((src, next(i for i, r in enumerate(json.load(open(f'{SRC}/{src}.json'))['rules']) if re.fullmatch(r['path'], path))))
    print('PASS' if ok else 'FAIL', src, path, params, 'rows', t.num_rows, {k: m.get(k) for k in ('more', 'next', 'cut_to_limit', 'refused')})
for f in sorted(glob.glob(f'{SRC}/*.json')):
    if re.search(r'\.(types|params)\.json$', f): continue
    for i, r in enumerate(json.load(open(f)).get('rules') or []):
        if 'limit_as' in r and (os.path.basename(f)[:-5], i) not in seen: bad += 1; print('FAIL no case for', os.path.basename(f), r['path'])
sys.exit(bad > 0)
