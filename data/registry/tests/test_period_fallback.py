#!/usr/bin/env python3
"""period_fallback (quantum-reviewer@767f11d 12-06, dividends): declared rows visible at declaration_date 23:59:59 ET
(daily cadence: the period close, D+1 00:00 ET, is the later bound); undeclared rows (declaration_date null) visible at
ex_dividend_date 00:00 ET instead of never. visible_sql refuses the key. RED on the pre-change code: the undeclared row
has visible_at NaT and never passes visible(). Usage: python3 tests/test_period_fallback.py (exit 0 = pass)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import visible

N = 'test_period_fallback'
E = {'name': N, 'asof_cadence': 'daily', 'asof_basis': 'period', 'period_col': 'declaration_date',
     'release': {'bdays': 0, 'at': '23:59:59'},
     'period_fallback': {'col': 'ex_dividend_date', 'at': '00:00:00', 'basis': 'modelled_ex'}}
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E
df = pd.DataFrame({'declaration_date': ['2026-11-10', None], 'ex_dividend_date': ['2026-11-20', '2026-11-25'], 'id': ['decl', 'undecl']})
ET = 'America/New_York'
T = lambda s: pd.Timestamp(s, tz=ET).tz_convert('UTC')
bad = 0
def chk(t, want_ids, why):
    global bad
    got = sorted(visible.visible(N, df, T(t)).id)
    ok = got == sorted(want_ids); bad += not ok
    print('PASS' if ok else 'FAIL', why, t, got)
chk('2026-11-10 23:59:58', [], 'declared hidden before 23:59:59 on its declaration date')
chk('2026-11-11 00:00:00', ['decl'], 'declared visible after declaration day')
chk('2026-11-24 23:59:59', ['decl'], 'undeclared hidden before ex_date 00:00')
chk('2026-11-25 00:00:00', ['decl', 'undecl'], 'undeclared visible at ex_date 00:00')
try:
    visible.visible_sql(N, T('2026-11-25')); print('FAIL visible_sql did not refuse'); bad += 1
except visible.NoRule: print('PASS visible_sql refuses period_fallback')
except Exception as x: print('PASS? visible_sql raised', type(x).__name__, str(x)[:80])
sys.exit(1 if bad else 0)
