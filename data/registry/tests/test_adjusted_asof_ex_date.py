#!/usr/bin/env python3
"""visible.adjusted_asof applies a split only from its ex-date on, not from its announcement (thread-tradedesk-10 2026-12-29).
Usage: python3 tests/test_adjusted_asof_ex_date.py   (exit 0 = pass)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd, visible
visible.visible = lambda name, df, t, **k: df[pd.to_datetime(df.available_utc, utc=True) <= t]   # the visibility rule has its own tests
S = pd.DataFrame([('X', '2026-12-07', 3.0, '2026-11-04T21:00:00Z'), ('X', '2026-06-01', 2.0, '2026-05-01T21:00:00Z'),
                  ('Y', '2026-12-07', 0.1, '2026-12-08T21:00:00Z')], columns=['ticker', 'ex_date', 'price_divisor', 'available_utc'])
D = pd.DataFrame({'ticker': ['X', 'X', 'Y'], 'date': ['2026-05-29', '2026-12-02', '2026-12-02'], 'c': [600.0, 450.0, 10.0], 'v': [1.0, 1.0, 1.0]})
bad = 0
for t, want in [('2026-12-03T07:30:00', [2.0, 1.0, 1.0]),        # announced, ex-date ahead: only the June split
                ('2026-12-06T23:59:59', [2.0, 1.0, 1.0]),        # last second before the ex-date, New York
                ('2026-12-07T04:59:00Z', [2.0, 1.0, 1.0]),       # the same evening given in UTC: already 12-07 there
                ('2026-12-07T00:00:00', [6.0, 3.0, 1.0]),        # ex-date
                ('2026-12-09T00:00:00', [6.0, 3.0, 0.1])]:       # Y was first visible after its ex-date
    d = visible.adjusted_asof(D, t, splits=S); got = d.adj_factor.round(9).tolist()
    ok = got == want and (d.c_adj - d.c / d.adj_factor).abs().max() < 1e-9 and (d.v_adj - d.v * d.adj_factor).abs().max() < 1e-9
    print('PASS' if ok else 'FAIL', t, got, 'want', want); bad += not ok
sys.exit(1 if bad else 0)
