#!/usr/bin/env python3
"""As-of twins of the FOMC and macro release calendars (massive 11-18, lab-12 / quantum-navigator):
  fomc_calendar_v3_pit.parquet, econ_release_calendar_v2_pit.parquet = source columns + schedule_known_at (+ outcome_known_at).
schedule_known_at (INFERRED, conservative): a SCHEDULED row of calendar year Y is knowable from Y-1-12-01 00:00 ET (the Fed and
BLS/BEA publish next year's dates by late summer / autumn; Dec 1 is later than every year checked by hand, not measured per year).
Unscheduled / conference-call / notation-vote FOMC rows are knowable only at their statement time.
outcome_known_at (FOMC): decision_date + statement_time_et ET. The target/decision fields are nulled before it (field_avail).
⚠️ econ release dates are FRED realtime dates, i.e. the ACTUAL release date: a release that was RESCHEDULED (2013 and 2025 shutdowns,
2018-19 lapse) shows its new date from Dec 1 of the prior year, earlier than anyone knew of the move. Rows in those windows carry
rescheduled_window=True; a strict replay should not trade on their dates before the move was announced."""
import os, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
ET = 'America/New_York'


def et(s): return pd.to_datetime(s, errors='coerce').dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')


f = pd.read_parquet(R + 'fomc_calendar_v3.parquet')
d = pd.to_datetime(f.decision_date)
stmt = et(f.decision_date.astype(str) + ' ' + f.statement_time_et.fillna('14:00').astype(str))
early = et((d.dt.year - 1).astype(str) + '-12-01')
f['schedule_known_at'] = early.where(f.kind == 'scheduled', stmt)
f['outcome_known_at'] = stmt
o = R + 'fomc_calendar_v3_pit.parquet'; f.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
e = pd.read_parquet(R + 'econ_release_calendar_v2.parquet')
rd = pd.to_datetime(e.release_date)
e['schedule_known_at'] = et((rd.dt.year - 1).astype(str) + '-12-01')
win = [('2013-10-01', '2013-11-30'), ('2018-12-22', '2019-03-31'), ('2025-10-01', '2026-01-31')]
e['rescheduled_window'] = False
for a, b in win: e.loc[(rd >= a) & (rd <= b), 'rescheduled_window'] = True
o = R + 'econ_release_calendar_v2_pit.parquet'; e.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
print('fomc', len(f), 'econ', len(e), 'econ rescheduled-window rows', int(e.rescheduled_window.sum()))
