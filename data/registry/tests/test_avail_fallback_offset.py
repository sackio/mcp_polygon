#!/usr/bin/env python3
"""avail_fallback.offset_s (quantum-data 12-09, benzinga_*_vintages_v1): avail_col landed_at; rows with landed_at null (captures
before 12-06) are visible at captured_at + 900 s, the builder's own fill. Rows WITH landed_at use it unchanged. visible_sql refuses
the key. RED on the pre-change code: the null row is visible at captured_at, 900 s early. Usage: python3 tests/test_avail_fallback_offset.py"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import visible

N = 'test_avail_fallback_offset'
E = {'name': N, 'asof_cadence': 'minute', 'avail_col': 'landed_at', 'avail_fallback': {'col': 'captured_at', 'offset_s': 900}}
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E
U = lambda s: pd.Timestamp(s, tz='UTC')
df = pd.DataFrame({'id': ['old', 'new'], 'captured_at': [U('2026-12-01 11:50'), U('2026-12-08 11:50')],
                   'landed_at': [pd.NaT, U('2026-12-08 11:51:10')]})
df['landed_at'] = df['landed_at'].astype('datetime64[ns, UTC]')
bad = 0
def chk(t, want, why):
    global bad
    got = sorted(visible.visible(N, df, U(t)).id); ok = got == sorted(want); bad += not ok
    print('PASS' if ok else 'FAIL', why, t, got)
chk('2026-12-01 12:05:59', [], 'null-landed row hidden before captured_at + 900 s, minute close')
chk('2026-12-01 12:06:00', ['old'], 'null-landed row visible at the minute close after captured_at + 900 s')
chk('2026-12-08 11:51:59', ['old'], 'landed row hidden before landed_at (no offset on it)')
chk('2026-12-08 11:52:00', ['old', 'new'], 'landed row visible at landed_at')
old = df[df.id == 'old'].drop(columns=['landed_at'])   # a capture that predates the landed_at column entirely
got = list(visible.visible_at(N, old)); ok = got == [U('2026-12-01 12:06')]; bad += not ok
print('PASS' if ok else 'FAIL', 'absent landed_at column -> captured_at + 900 s', got)
try:
    visible.visible_sql(N); print('FAIL visible_sql did not refuse'); bad += 1
except visible.NoRule as e:
    print('PASS visible_sql refuses:', e)
sys.exit(1 if bad else 0)
