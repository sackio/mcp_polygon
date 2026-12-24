#!/usr/bin/env python3
"""As-of twins of the FOMC and macro release calendars (massive 11-18, lab-12 / quantum-navigator):
  fomc_calendar_v3_pit.parquet, econ_release_calendar_v2_pit.parquet = source columns + schedule_known_at (+ outcome_known_at).
schedule_known_at (INFERRED, conservative): a SCHEDULED row of calendar year Y is knowable from Y-1-12-01 00:00 ET (the Fed and
BLS/BEA publish next year's dates by late summer / autumn). FOMC: checked for every year 2003-2027 against the Fed's press releases,
earliest 2002-07-05, latest 2025-09-05 (2027; revised 2026-11-12). A date moved after that is in MOVED. BLS/BEA: not measured per year.
Unscheduled / conference-call / notation-vote FOMC rows: no verified press-release time in the source (time_source=convention), and
the convention time was early on several (quantum-reviewer 8874753: 2008-01-21 announced 01-22 08:20, 2008-10-07 10-08 07:00,
2020-03-02 03-03 10:00, 2020-03-15 17:00, 2010-05-09 Sunday evening). So both schedule_known_at and outcome_known_at = END OF THE
NEXT DAY (decision_date + 1, 23:59:59 ET) unless statement_time_et_tape gives an observed time.
outcome_known_at (scheduled FOMC): decision_date + max(statement_time_et, era floor) ET. Era floor 14:15 through 2012, 14:00 from 2013;
12:30 only on the 2011-12 press-conference days (2011-04-27 + SEP meetings 2011-06-22..2012-12-12, list below from the Fed record).
A tape-detected 12:30 elsewhere caught another spike (quantum-reviewer 4dd5ab09: 2004-06-30, 2008-10-29, 2011-09-21 were 14:15). The target/decision fields are nulled before it (field_avail).
event_at (FOMC; the store's event_time): decision_date at the statement time the Fed set beforehand (the era floor above; 2013-01-30 was still
14:15), in UTC. Not from the tape, so it says nothing the schedule did not. Unscheduled, call and notation-vote rows and 2003-09-15 had no
set time: 00:00 ET of decision_date. Four rows differ from outcome_known_at, which stays at the later tape time.
⚠️ econ release dates are FRED realtime dates, i.e. the ACTUAL release date: a release that was RESCHEDULED (2013 and 2025 shutdowns,
2018-19 lapse) shows its new date from Dec 1 of the prior year, earlier than anyone knew of the move. Rows in those windows carry
rescheduled_window=True; a strict replay should not trade on their dates before the move was announced."""
import os, sys, pandas as pd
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
# A scheduled date that differs from the one the Fed first published for that year is known only from the Fed's own notice of the
# change (2026-12-23; first published dates of 2003-2027 read from the Fed's yearly press releases, all before Dec 1 of Y-1).
MOVED = {'2006-10-25': '2006-07-21 00:00:00',   # expanded to two days, press release 2006-07-20 (no time given)
         '2009-08-12': '2009-07-15 14:00:00',   # one day -> two: minutes of the June meeting
         '2009-09-23': '2009-09-02 14:00:00',   # minutes of the August meeting
         '2009-12-16': '2009-11-24 14:00:00',   # minutes of the November meeting
         '2011-09-21': '2011-08-27 00:00:00',   # one day -> two: Bernanke at Jackson Hole 2011-08-26
         '2012-08-01': '2012-05-16 14:00:00', '2012-09-13': '2012-05-16 14:00:00', '2012-12-12': '2012-05-16 14:00:00'}   # press release
moved = et(ds.map(MOVED))
f['schedule_known_at'] = early.where(moved.isna(), moved).where(sch, unsch)
# 2009-03-18: the January minutes (2009-02-18) still said March 17 and no notice of the change was found: known at the statement.
# 2003-09-15: not in the 2003 schedule (September 16 only): known at the end of the next day, like an unscheduled meeting.
f.loc[ds == '2009-03-18', 'schedule_known_at'] = stmt[ds == '2009-03-18']
f.loc[ds == '2003-09-15', 'schedule_known_at'] = eod1[ds == '2003-09-15']
f['outcome_known_at'] = stmt.where(sch, unsch).where(ds != '2003-09-15', eod1)
f['event_at'] = floor.where(ds != '2013-01-30', et(ds + ' 14:15')).where(sch & (ds != '2003-09-15'), et(ds))
OUT = sys.argv[1].rstrip('/') + '/' if len(sys.argv) > 1 else R
o = OUT + 'fomc_calendar_v3_pit.parquet'; f.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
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
o = OUT + 'econ_release_calendar_v2_pit.parquet'; e.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
print('fomc', len(f), 'econ', len(e), 'econ rescheduled-window rows', int(e.rescheduled_window.sum()))
