#!/usr/bin/env python3
"""quantum-data 12-26, plan:P20. (1) 01:00-01:59 ET happens twice on the fall-back day: minute and hourly rows there must close at the next
UTC minute/hour, not get no visible time. (2) capture_floor: a row captured at or after `from` is never visible before its capture.
RED on the code before. Usage: python3 tests/test_fall_back_hour_and_capture_floor.py"""
import os, sys
sys.path.insert(0, os.environ.get('VISIBLE_DIR') or os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import duckdb, pandas as pd
import visible
U = lambda s: pd.Timestamp(s, tz='UTC'); bad = 0
def ok(c, why, got=''):
    global bad
    bad += not c; print('PASS' if c else 'FAIL', why, got)
ts = pd.Series(pd.date_range('2026-10-31T00:00:30Z', '2026-11-02T00:00:30Z', freq='17min').append(pd.date_range('2026-03-08T04:00Z', '2026-03-08T10:00Z', freq='17min')))
for cad, u in (('hourly', 'h'), ('minute', 'min')):
    got = visible.period_close(ts, cad); want = ts.dt.floor(u) + pd.Timedelta(1, u)
    ok(bool((got.notna()).all() and (got == want).all()), cad + ' close on both clock-change days')
    c = duckdb.connect(); c.execute("set timezone='America/New_York'"); c.register('t', pd.DataFrame({'p': ts.reset_index(drop=True)}))
    s = c.execute(f"select epoch_ns({visible._sql_close('p', cad)}) v from t").df().v
    ok(bool((s.to_numpy() == want.astype('datetime64[ns, UTC]').astype('int64').to_numpy()).all()), cad + ' close, SQL form')
N = 'test_capture_floor'
E = {'name': N, 'asof_cadence': 'daily', 'asof_basis': 'period', 'period_col': 'filed', 'release': {'calendar': 'XNYS', 'bdays': 1, 'at': '16:00:00'},
     'capture_floor': {'col': 'cap', 'from': '2026-12-13'}, 'period_fallback': {'col': 'date', 'at': '23:59:59'}}
visible._entry = lambda name, _e=visible._entry: E if name.rstrip('/') == N else _e(name)
visible._CAT.setdefault('d', {})[N] = E
df = pd.DataFrame({'filed': ['2026-12-23', '2026-12-23', '2010-05-03', None], 'date': [None, None, None, '2026-12-22'],
                   'cap': [U('2026-12-24 12:20'), U('2026-12-26 12:20'), U('2026-10-16 07:21'), U('2026-12-26 12:16')]})
got = list(visible.visible_at(N, df))
want = [U('2026-12-24 21:00'), U('2026-12-26 12:20'), U('2010-05-04 20:00'), U('2026-12-26 12:16')]
ok(got == want, 'next session 16:00 ET; late capture floors; backfill keeps its rule; fallback row floors', got)
try: visible.visible_sql(N); ok(False, 'visible_sql did not refuse')
except visible.NoRule: ok(True, 'visible_sql refuses capture_floor')
sys.exit(1 if bad else 0)
