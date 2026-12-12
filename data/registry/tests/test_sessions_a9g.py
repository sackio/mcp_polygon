"""a9g test (12-08): a read at 2024-03-01 sees every 2024 session; UNSCHED closures are scheduled+revisable before the notice, CLOSED after."""
import sys, os, pandas as pd
S = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, S)
import visible
import exchange_calendars as xc
RD = os.environ.get('RD', os.path.join(os.path.dirname(S), 'refdata'))
for name, f in [('us_equity_rth_sessions_v1', 'us_equity_rth_sessions_v1.parquet'), ('us_equity_session_phases_v1', 'us_equity_session_phases_v1.parquet')]:
    df = pd.read_parquet(f'{RD}/{f}')
    if 'phase' in df: df = df[df.phase == 'regular']
    want = set(xc.get_calendar('XNYS', start='2024-01-02', end='2024-12-31').sessions.strftime('%Y-%m-%d'))
    v = visible.visible(name, df, '2024-03-01 09:00')
    got = set(v[(v.date.str[:4] == '2024') & (v.session_type != 'CLOSED')].date)
    assert got == want, (name, len(got), len(want)); print(name, '2024-03-01 read: 2024 sessions', len(got), '== exchange_calendars', len(want))
    assert set(v[v.date.str[:4] == '2028'].date), 'later years visible too'
    for t, exp in [('2024-12-30 12:00', 'FULL'), ('2025-01-01 12:00', 'CLOSED')]:   # Carter: notice 2024-12-30 23:59 ET, visible at the minute close 2024-12-31 05:00Z
        r = visible.visible(name, df, t); r = r[r.date == '2025-01-09'].iloc[0]
        assert r.session_type == exp, (name, t, r.session_type)
        ru = r.get('revisable_until')
        assert (pd.notna(ru) and str(ru).startswith('2024-12-31 05:00')) if exp == 'FULL' else pd.isna(ru), (name, t, ru)
        print(name, t, '2025-01-09', r.session_type, 'revisable_until', ru)
    assert visible.visible(name, df, '2024-03-01 09:00').query("date=='2024-03-04'").revisable_until.isna().all()
# ADOPTED (12-12, quantum-data): Juneteenth 2022+ is a scheduled session until the SEC notice 2021-10-05 (visible 10-06 03:59Z),
# a holiday after; before this fix a 2020 replay saw 2022-06-20 as a HOLIDAY known from 2003 (lookahead)
v2 = pd.read_parquet(f'{RD}/us_equity_rth_sessions_v2.parquet')
for t, exp in [('2020-09-13 12:00', 'FULL'), ('2021-10-05 12:00', 'FULL'), ('2021-10-06 12:00', 'HOLIDAY')]:
    r = visible.visible('us_equity_rth_sessions_v2', v2, t).query("date=='2022-06-20'").iloc[0]
    assert r.session_type == exp, ('us_equity_rth_sessions_v2', t, r.session_type); print('us_equity_rth_sessions_v2', t, '2022-06-20', r.session_type)
print('PASS')
