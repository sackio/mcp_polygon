#!/usr/bin/env python3
"""builders/_keep_held.py: a rebuild adds rows and never changes one already written (massive/p1wn).
Usage: python3 tests/test_keep_held.py   (exit 0 = pass)"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'builders'))
import pandas as pd, _keep_held as K
def A(rows):
    d = pd.DataFrame(rows, columns=['series', 'date', 'value', 'realtime_start', 'realtime_end', 'inferred']); d['date'] = pd.to_datetime(d.date); d['realtime_start'] = pd.to_datetime(d.realtime_start)
    d['pit_floor'] = False; d['available_at'] = (d.realtime_start + pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC'); return d
def rows(d, s): return [(str(r.date)[:10], r.value, str(r.realtime_start)[:10], r.realtime_end, r.inferred) for r in d[d.series == s].itertuples()]
held = A([('P', '2026-12-22', 1.0, '2026-12-23', None, True), ('P', '2026-12-23', 2.0, '2026-12-24', None, True), ('G', '2023-12-26', 5.0, '2023-12-27', None, True),
          ('V', '2026-11-30', 7.0, '2026-12-18', None, False), ('D', '2019-12-31', 7.4, '2020-01-02', '2019-12-30', True), ('D', '2019-12-31', 22.65, '2020-01-02', None, True)])
new = A([('P', '2026-12-22', 1.0, '2026-12-23', None, True), ('P', '2026-12-23', 2.5, '2026-12-24', None, True), ('P', '2026-12-24', 3.0, '2026-12-25', None, True), ('P', '2026-12-27', 4.0, '2026-12-28', None, True),
         ('V', '2026-11-30', 7.0, '2026-12-18', '2026-12-27', False), ('V', '2026-11-30', 7.1, '2026-12-28', None, False),
         ('D', '2019-12-31', 7.4, '2020-01-02', '2019-12-30', True), ('D', '2019-12-31', 22.65, '2020-01-02', None, True), ('N', '2020-01-01', 9.0, '2020-01-02', None, True)])
u, n = K.alfred(held, new, '2026-12-29', {'P', 'N'}); print(n)
assert rows(u, 'P') == [('2026-12-22', 1.0, '2026-12-23', None, True), ('2026-12-23', 2.0, '2026-12-24', None, True), ('2026-12-23', 2.5, '2026-12-29', None, True),   # revised without a vintage: a new row
                        ('2026-12-24', 3.0, '2026-12-29', None, True), ('2026-12-27', 4.0, '2026-12-28', None, True)]                                                   # first seen late / on time
assert rows(u, 'G') == rows(held, 'G')                                                                      # no longer served: stays
assert rows(u, 'V') == [('2026-11-30', 7.0, '2026-12-18', None, False), ('2026-11-30', 7.1, '2026-12-28', None, False)]   # realtime_end as first written
assert rows(u, 'D') == rows(held, 'D') and rows(u, 'N') == rows(new, 'N')
assert str(u[(u.series == 'P') & (u.value == 2.5)].available_at.iloc[0]) == '2026-12-30 05:00:00+00:00' and (u.dtypes == held.dtypes).all()
assert K.alfred(u, new, '2026-12-29', {'P', 'N'})[0].equals(u)                                               # again on the same day
v = new.copy(); v.loc[(v.series == 'P') & (v.value == 2.5), 'value'] = 2.6
assert K.alfred(u, v, '2026-12-29', {'P'})[0].equals(u) and rows(K.alfred(u, v, '2026-12-30', {'P'})[0], 'P')[3][1:3] == (2.6, '2026-12-30')   # second change: next day
x = K.alfred(held, A([('V', '2026-11-30', 7.1, '2026-12-01', None, True)]), '2026-12-29', {'V'})[0]
assert rows(x, 'V')[1:] == [('2026-11-30', 7.1, '2026-12-29', None, True)]                                    # vintages refused for one run: no figure dated early

def C(rows):
    d = pd.DataFrame(rows, columns=['event_at', 'agency', 'release', 'highImpact']); d['event_at'] = pd.to_datetime(d.event_at, utc=True); d['date'] = pd.Timestamp('2025-08-22'); return d
h = C([('2026-12-16T15:00Z', 'BLS', 'Fatal', False), ('2026-12-20T15:00Z', 'BLS', 'CPI', True), ('2027-01-05T15:00Z', 'BLS', 'Moved', False), (None, 'Fed', 'Unscheduled', True)])
w = C([('2026-11-20T15:00Z', 'BLS', 'TFP', False), ('2026-12-20T15:00Z', 'BLS', 'CPI', False), ('2027-01-06T15:00Z', 'BLS', 'Moved', False)])
d, late = K.calendar(h, w, '2026-12-29T20:00Z')
assert d.equals(C([('2026-12-16T15:00Z', 'BLS', 'Fatal', False), ('2026-12-20T15:00Z', 'BLS', 'CPI', True), ('2027-01-06T15:00Z', 'BLS', 'Moved', False), (None, 'Fed', 'Unscheduled', True)])), d
assert late.release.tolist() == ['TFP']
print('PASS')
