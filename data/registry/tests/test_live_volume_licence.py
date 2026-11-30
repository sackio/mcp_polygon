#!/usr/bin/env python3
"""live-volume-1130 (quantum-navigator 11-30 14:37Z, INTERIM to 2026-12-12): stock_day_aggs_final_v1 v/transactions on rows dated
before 11-14 are served to a LIVE read (no replay book, asof within 10 min of now) and stay null for a past asof or a replay book.
Usage: test_live_volume_licence.py [REGISTRY_DIR]   exit 0 = pass"""
import os, sys, warnings
warnings.simplefilter('ignore')
REG = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REG); os.environ.pop('REGISTRY_REPLAY_BOOK', None)
import pandas as pd, load as L
now = pd.Timestamp.now(tz='America/New_York').floor('min')
def rd(a):
    d = L.load('stock_day_aggs_final_v1', cols=['ticker', 'date', 'c', 'v', 'transactions'],
               filters=[('ticker', '==', 'AAPL'), ('date', '>=', '2026-10-20'), ('date', '<=', '2026-11-13')], asof=a)
    return d
a = rd(now); b = rd(now - pd.Timedelta(hours=1)); os.environ['REGISTRY_REPLAY_BOOK'] = 'test-book'; c = rd(now)
checks = [('live: pre-11-14 v served', len(a) > 10 and a.v.notna().all() and a.attrs.get('licence') == 'live-volume-1130'),
          ('past asof (-1h): v null', len(b) == len(a) and b.v.isna().all() and not b.attrs.get('licence')),
          ('replay book at live asof: v null', len(c) == len(a) and c.v.isna().all() and not c.attrs.get('licence'))]
bad = 0
for n, ok in checks: bad += not ok; print('PASS' if ok else 'FAIL', n)
sys.exit(1 if bad else 0)
