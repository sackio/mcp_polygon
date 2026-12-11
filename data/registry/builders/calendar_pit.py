#!/usr/bin/env python3
"""As-of twins of the FOMC and macro release calendars (massive 11-18, lab-12 / quantum-navigator):
  fomc_calendar_v3_pit.parquet, econ_release_calendar_v2_pit.parquet = source columns + schedule_known_at (+ outcome_known_at).
schedule_known_at (INFERRED, conservative): a SCHEDULED row of calendar year Y is knowable from Y-1-12-01 00:00 ET (the Fed and
BLS/BEA publish next year's dates by late summer / autumn; Dec 1 is later than every year checked by hand, not measured per year).
Unscheduled / conference-call / notation-vote FOMC rows: no verified press-release time in the source (time_source=convention), and
the convention time was early on several (quantum-reviewer 8874753: 2008-01-21 announced 01-22 08:20, 2008-10-07 10-08 07:00,
2020-03-02 03-03 10:00, 2020-03-15 17:00, 2010-05-09 Sunday evening). So both schedule_known_at and outcome_known_at = END OF THE
NEXT DAY (decision_date + 1, 23:59:59 ET) unless statement_time_et_tape gives an observed time.
outcome_known_at (scheduled FOMC): decision_date + max(statement_time_et, era floor) ET. Era floor 14:15 through 2012, 14:00 from 2013;
12:30 only on the 2011-12 press-conference days (2011-04-27 + SEP meetings 2011-06-22..2012-12-12, list below from the Fed record).
A tape-detected 12:30 elsewhere caught another spike (quantum-reviewer 4dd5ab09: 2004-06-30, 2008-10-29, 2011-09-21 were 14:15). The target/decision fields are nulled before it (field_avail).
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
sch = f.kind == 'scheduled'
PRESS = {'2011-04-27', '2011-06-22', '2011-11-02', '2012-01-25', '2012-04-25', '2012-06-20', '2012-09-13', '2012-12-12'}
ds = f.decision_date.astype(str).str[:10]
floor = et(ds + ' ' + pd.Series(['12:30' if x in PRESS else ('14:15' if x < '2013' else '14:00') for x in ds], index=f.index))
stmt = stmt.where(stmt >= floor, floor)
tape = et(f.decision_date.astype(str) + ' ' + f.statement_time_et_tape.astype(str)).where(f.statement_time_et_tape.notna())
eod1 = et((d + pd.Timedelta(days=1)).dt.strftime('%Y-%m-%d') + ' 23:59:59')
unsch = tape.fillna(eod1)
f['schedule_known_at'] = early.where(sch, unsch)
f['outcome_known_at'] = stmt.where(sch, unsch)
o = R + 'fomc_calendar_v3_pit.parquet'; f.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
e = pd.read_parquet(R + 'econ_release_calendar_v2.parquet')
rd = pd.to_datetime(e.release_date)
e['schedule_known_at'] = et((rd.dt.year - 1).astype(str) + '-12-01')
win = [('2013-10-01', '2013-11-30'), ('2018-12-22', '2019-03-31'), ('2025-10-01', '2026-01-31')]
e['rescheduled_window'] = False
for a, b in win: e.loc[(rd >= a) & (rd <= b), 'rescheduled_window'] = True
# quantum-reviewer f833bf1 (12-11): a rescheduled row's date is not known before the move was announced; with no announcement source,
# it is visible only at the release itself (release_date + release_time_et ET).
rw = e.rescheduled_window
e.loc[rw, 'schedule_known_at'] = et(e.loc[rw, 'release_date'].astype(str) + ' ' + e.loc[rw, 'release_time_et'].fillna('00:00').astype(str))
o = R + 'econ_release_calendar_v2_pit.parquet'; e.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
print('fomc', len(f), 'econ', len(e), 'econ rescheduled-window rows', int(e.rescheduled_window.sum()))
