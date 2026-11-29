#!/usr/bin/env python3
"""release {"calendar": "XNYS", "bdays": 1, "at": "14:55:59"} = the next NYSE session after D at 14:55:59 ET, the
stock_day_aggs rule (quantum-navigator 11-29 bf3515f4, massive/pa8, plan:P1; quantum-data restamp qd-sda-dry2).
The same cases are checked in visible_at (pandas) and visible_sql (DuckDB): Fri->Mon, the day before each holiday,
unscheduled closures (Carter 2025-01-09, Sandy 2012-10-29/30), year end, and a DST week.
RED on the pre-fix code (3d7d137): calendar is ignored and BDay(1) lands on the closed day (2025-07-03 -> 07-04),
and 'at' with seconds fails to parse.
Usage: python3 tests/test_release_xnys.py   (exit 0 = pass)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import visible

N = 'test_release_xnys'
E = {'name': N, 'asof_cadence': 'daily', 'asof_basis': 'period', 'period_col': 'date',
     'release': {'calendar': 'XNYS', 'bdays': 1, 'at': '14:55:59'}}
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E

cases = [('2026-11-20', '2026-11-23 14:55:59'),   # Fri -> Mon
         ('2026-11-24', '2026-11-25 14:55:59'),   # plain weekday
         ('2026-11-25', '2026-11-27 14:55:59'),   # day before Thanksgiving -> Fri (early close day still a session)
         ('2025-07-03', '2025-07-07 14:55:59'),   # before Independence Day (Fri) -> Mon
         ('2025-01-08', '2025-01-10 14:55:59'),   # Carter national day of mourning, unscheduled
         ('2024-12-31', '2025-01-02 14:55:59'),   # year end
         ('2012-10-26', '2012-10-31 14:55:59'),   # Sandy: Mon+Tue closed
         ('2026-03-06', '2026-03-09 14:55:59'),   # DST starts Sun 03-08: 18:55:59Z, not 19:55:59Z
         ('2025-12-24', '2025-12-26 14:55:59'),   # Christmas Eve -> 12-26
         ('2001-09-10', '2001-09-17 14:55:59'),   # 9/11: 09-11..14 closed (closure list extended to 1990)
         ('1994-04-26', '1994-04-28 14:55:59')]   # Nixon national day of mourning 04-27
df = pd.DataFrame({'date': [d for d, _ in cases]})
want = pd.Series([pd.Timestamp(w, tz='America/New_York').tz_convert('UTC') for _, w in cases])

bad = 0
try:
    got = visible.visible_at(N, df).reset_index(drop=True)
except Exception as x:
    got = pd.Series([None] * len(cases)); print('FAIL visible_at raised', type(x).__name__, x)
for i, (d, w) in enumerate(cases):
    ok = got[i] is not None and not pd.isna(got[i]) and got[i] == want[i]
    bad += not ok; print('PASS' if ok else 'FAIL', 'pandas', d, '->', got[i], 'want', want[i])

import duckdb
try:
    q = visible.visible_sql(N)['visible_at']
    con = duckdb.connect(); con.execute("SET TimeZone='UTC'"); con.register('t', df)
    sq = [pd.Timestamp(x).tz_convert('UTC') if x is not None else None for (x,) in con.execute(f'SELECT {q} FROM t').fetchall()]
except Exception as x:
    sq = [None] * len(cases); print('FAIL visible_sql raised', type(x).__name__, str(x)[:200])
for i, (d, w) in enumerate(cases):
    ok = sq[i] is not None and sq[i] == want[i]
    bad += not ok; print('PASS' if ok else 'FAIL', 'sql   ', d, '->', sq[i], 'want', want[i])

# the plain-bdays form is unchanged (FRED-style {"bdays": 1, "at": "16:00"})
E['release'] = {'bdays': 1, 'at': '16:00'}
g = visible.visible_at(N, pd.DataFrame({'date': ['2025-07-03']})).iloc[0]
ok = g == pd.Timestamp('2025-07-04 16:00', tz='America/New_York').tz_convert('UTC')
bad += not ok; print('PASS' if ok else 'FAIL', 'bdays form unchanged', g)
sys.exit(1 if bad else 0)
