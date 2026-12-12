#!/usr/bin/env python3
"""us_equity_session_phases_v1 (+ us_equity_rth_sessions_v1): US equity trading phases per session, as registered datasets (quantum-navigator d8dadf93 +
0f28c0f7; Ben #quantum-navigator 12-07 01:47Z/01:49Z: no hard-coded phases in the engine; plan:P20).
One row per (date, phase): phase in overnight|pre|regular|post, start_ns/end_ns (UTC ns), session_type, known_at, source.
  regular   XNYS RTH open/close straight from the exchange_calendars package (XNYS), version PINNED below and recorded in every
            row's source (Ben #quantum-navigator 12-08 13:54Z: no CSV export; quantum-navigator 3c8ddc1a). Half days close 13:00 ET.
            source_rows_sha256 = sha256 of the package's (date, open_ns, close_ns, session_type) rows.
  pre       04:00 ET -> regular open (SIP/Nasdaq/NYSE Arca extended hours).
  post      regular close -> 20:00 ET (half day: 13:00 -> 17:00 ET) (SIP/Nasdaq/NYSE Arca extended hours).
  overnight 20:00 ET of the calendar day before -> 04:00 ET (Blue Ocean ATS overnight session, launched 2021; rows only from
            OVERNIGHT_FROM). INFERRED from venue rules, not per-date measured; Alpaca's clock/calendar expose no overnight phase.
known_at: every scheduled session is known from the start of the table, 2003-01-02 00:00 ET (Ben #quantum-navigator 12-08 15:58Z,
a9g: replay reads the full exchange_calendars XNYS table at any clock t; no one-year rule; this replaced Jan 1 of the prior year).
Rows are VERSIONS (latest_per [date, phase]): each UNSCHEDULED closure has v1 rows (as scheduled, known from the table start) and v2
rows session_type CLOSED (start/end null) known at the announcement, so a replay before it still sees the day as scheduled; a read
of the v1 row before the notice is REVISABLE (visible.py marks it: column revisable_until = the notice).
'restamp' (12-08): rewrites known_at in place for the rows stamped by the old Jan-1 rule (every row except the closure notices).
APPEND-ONLY (12-08): the existing file is the version history. A (date, phase) whose latest version differs from what the package
now says gets a NEW version row with known_at = this build's time (when we learned it: late, never early); a scheduled date the
package drops becomes a CLOSED version at build time; nothing already written is changed. An UNSCHED closure added to the table
after its notice is stamped max(notice, build); the six already in the store keep their notice times.
Writes TWO files: us_equity_session_phases_v1.parquet (the per-phase rows above) and us_equity_rth_sessions_v1.parquet (its
ORIGINAL shape, kept stable for readers: date, open_ns, close_ns, session_type, known_at, source_rows_sha256 = the regular-phase
rows). A schema change ships under a new name, never under an existing one (tradedesk-109 9f883246).
'adopt' (12-12): inserts the ADOPTED holidays (Juneteenth 2022+) as FULL from the table start + CLOSED from the notice.
Usage: us_equity_rth_sessions.py [restamp|adopt]  (last line 'sessions')."""
import os, sys, hashlib, pandas as pd
import exchange_calendars as xcals
XC_PIN = '4.13.2'   # bump deliberately: a changed calendar then lands as new versions at build time, never rewrites history
if xcals.__version__ != XC_PIN:
    sys.exit(f'exchange_calendars {xcals.__version__} != pinned {XC_PIN}: refusing to build')
FIRST, LAST = '2003-01-02', '2028-12-29'   # same span as the 12-07 table; extend LAST deliberately (new dates land at build time)
RD = os.environ.get('SESSIONS_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'   # override for tests only
OUT = os.path.join(RD, 'us_equity_session_phases_v1.parquet'); OUT_RTH = os.path.join(RD, 'us_equity_rth_sessions_v1.parquet')
ET = 'America/New_York'; OVERNIGHT_FROM = '2021-02-01'
TABLE_KNOWN = pd.Timestamp(FIRST + ' 00:00', tz=ET).tz_convert('UTC')   # a9g: the whole table is known from its start
# known_at = the exchange's own closure notice, end of that ET day where the hour is not stated (late, never early). Audit 12-07
# (quantum-reviewer d412953): 2004-06-11 Reagan: SEC/NYSE notices dated 2004-06-07 (sec.gov/news/press/2004-77.htm);
# 2007-01-02 Ford: NYSE notice dated 2006-12-29 (Nasdaq 12-28; mondovisione NYSE Group release); 2012-10-29/30 Sandy: NYSE
# announcements 10-28 and 10-29 evenings; 2018-12-05 Bush: ICE/NYSE release 2018-12-01 (ir.theice.com); 2025-01-09 Carter:
# ICE/NYSE release 2024-12-30 (ir.theice.com, Bloomberg 2024-12-30); Carter died 2024-12-29.
UNSCHED = {'2004-06-11': '2004-06-07 23:59', '2007-01-02': '2006-12-29 23:59', '2012-10-29': '2012-10-28 23:59',
           '2012-10-30': '2012-10-29 23:59', '2018-12-05': '2018-12-01 23:59', '2025-01-09': '2024-12-30 23:59'}
# HOLIDAYS ADOPTED AFTER THE TABLE START (quantum-data 12-12, plan:P20): exchange_calendars lists Juneteenth for 2022+, but NYSE
# adopted it only by its Rule 7.2 amendment, SEC notice in the Federal Register 2021-10-05 (2021-21742; calendar release
# 2021-12-27). Like UNSCHED: the date is a scheduled FULL session known from the table start, CLOSED from the notice (late,
# never early). Before this, a 2020 replay saw 2022-06-20 as a holiday.
ADOPTED_NOTICE = {'Juneteenth National Independence Day': '2021-10-05 23:59'}
SRC_REG = f'exchange_calendars {XC_PIN} XNYS'
SRC_EXT = 'SIP/Nasdaq/NYSE Arca extended hours 04:00-09:30 and close-20:00 ET (half day post to 17:00)'
SRC_ON = 'Blue Ocean ATS overnight 20:00-04:00 ET (INFERRED venue rule)'
cal = xcals.get_calendar('XNYS', start=FIRST, end=LAST)
ss = cal.sessions
d = pd.DataFrame({'date': ss.strftime('%Y-%m-%d'), 'open_ns_utc': cal.opens.loc[ss].values.astype('datetime64[ns]').astype('int64'),
                  'close_ns_utc': cal.closes.loc[ss].values.astype('datetime64[ns]').astype('int64')})
d['session_type'] = 'FULL'; d.loc[d.date.isin(cal.early_closes.strftime('%Y-%m-%d')), 'session_type'] = 'HALF_DAY'
sha = hashlib.sha256(d.to_csv(index=False).encode()).hexdigest()
NOW = pd.Timestamp.now(tz='UTC').floor('s')
assert not set(UNSCHED) & set(d.date), 'an unscheduled-closure date is in the session table'
_hn = cal.regular_holidays.holidays(FIRST, LAST, return_name=True)
ADOPTED = {k.strftime('%Y-%m-%d'): (v, ADOPTED_NOTICE[v]) for k, v in _hn.items() if v in ADOPTED_NOTICE}
assert not set(ADOPTED) & (set(d.date) | set(UNSCHED)), 'an adopted-holiday date is in the session table'
ts = lambda day, hm: pd.Timestamp(f'{day} {hm}', tz=ET).value
def phases(day, o, c, half, known):
    post_end = ts(day, '17:00' if half else '20:00')
    rows = [(day, 'pre', ts(day, '04:00'), o, SRC_EXT), (day, 'regular', o, c, SRC_REG), (day, 'post', c, post_end, SRC_EXT)]
    if day >= OVERNIGHT_FROM:
        prev = (pd.Timestamp(day) - pd.Timedelta(days=1)).strftime('%Y-%m-%d')
        rows.insert(0, (day, 'overnight', ts(prev, '20:00'), ts(day, '04:00'), SRC_ON))
    return [dict(date=a, phase=p, start_ns=s, end_ns=e, known_at=known, source=src) for a, p, s, e, src in rows]
rows = []
for r in d.itertuples():
    known = TABLE_KNOWN
    for x in phases(r.date, int(r.open_ns_utc), int(r.close_ns_utc), r.session_type != 'FULL', known): x['session_type'] = r.session_type; rows.append(x)
for cd, ann in UNSCHED.items():
    known = TABLE_KNOWN
    v1 = phases(cd, ts(cd, '09:30'), ts(cd, '16:00'), False, known)
    for x in v1: x['session_type'] = 'FULL'; rows.append(x)
    for x in v1: rows.append(dict(x, start_ns=None, end_ns=None, session_type='CLOSED', known_at=pd.Timestamp(ann, tz=ET).tz_convert('UTC'), source='unscheduled closure announcement'))
for hd, (name, ann) in ADOPTED.items():
    v1 = phases(hd, ts(hd, '09:30'), ts(hd, '16:00'), False, TABLE_KNOWN)
    for x in v1: x['session_type'] = 'FULL'; rows.append(x)
    for x in v1: rows.append(dict(x, start_ns=None, end_ns=None, session_type='CLOSED', known_at=pd.Timestamp(ann, tz=ET).tz_convert('UTC'), source=f'holiday adopted: {name} (NYSE Rule 7.2, SEC notice FR 2021-10-05)'))
new = pd.DataFrame(rows)
new['start_ns'] = new.start_ns.astype('Int64'); new['end_ns'] = new.end_ns.astype('Int64')
new['known_at'] = pd.to_datetime(new.known_at, utc=True).astype('datetime64[us, UTC]'); new['source_rows_sha256'] = sha
COLS = ['date', 'phase', 'start_ns', 'end_ns', 'session_type', 'known_at', 'source', 'source_rows_sha256']
new = new[COLS]
V = ['start_ns', 'end_ns', 'session_type']
if len(sys.argv) > 1 and sys.argv[1] == 'restamp':   # one-off (a9g): Jan-1-of-prior-year stamps -> TABLE_KNOWN; notices untouched
    o = pd.read_parquet(OUT)[COLS]; ka = o.known_at.dt.tz_convert(ET)
    j1 = (ka.dt.month == 1) & (ka.dt.day == 1) & (ka.dt.hour == 0) & (ka.dt.minute == 0) & (ka.dt.year == o.date.str[:4].astype(int) - 1)
    assert not (j1 & (o.session_type == 'CLOSED')).any() and (o[~j1].source == 'unscheduled closure announcement').all(), 'unexpected stamps'
    o.loc[j1, 'known_at'] = TABLE_KNOWN; o['known_at'] = o.known_at.astype('datetime64[us, UTC]')
    print('restamp: known_at -> table start', int(j1.sum()), 'kept (closure notices)', int((~j1).sum()))
elif len(sys.argv) > 1 and sys.argv[1] == 'adopt':   # one-off (12-12): insert the ADOPTED dates' versions with their true stamps
    old = pd.read_parquet(OUT)[COLS]
    assert not old.date.isin(list(ADOPTED)).any(), 'adopted dates already present'
    o = pd.concat([old, new[new.date.isin(list(ADOPTED))]], ignore_index=True)
    print('adopt: inserted', int(new.date.isin(list(ADOPTED)).sum()), 'rows for', sorted(ADOPTED))
elif os.path.exists(OUT):
    old = pd.read_parquet(OUT)[COLS]
    if ADOPTED and not old.date.isin(list(ADOPTED)).any():
        sys.exit("REFUSED: adopted-holiday dates missing from the store; run 'adopt' once (append would stamp them at build time)")
    # the newest version of each (date, phase) as the store sees it; compare values, append only what changed (known_at = NOW)
    cur = old.sort_values('known_at').groupby(['date', 'phase'], as_index=False).last()
    want = new.sort_values('known_at').groupby(['date', 'phase'], as_index=False).last()
    m = cur.merge(want, on=['date', 'phase'], how='outer', suffixes=('_o', ''), indicator=True)
    same = lambda c: (m[c + '_o'].astype('object').where(m[c + '_o'].notna(), None) == m[c].astype('object').where(m[c].notna(), None))
    chg = m[(m._merge == 'right_only') | ((m._merge == 'both') & ~(same('start_ns') & same('end_ns') & same('session_type')))]
    gone = m[(m._merge == 'left_only') & (m.session_type_o != 'CLOSED')]
    # every appended version is known no earlier than this build: an UNSCHED closure added after its notice gets max(notice, build)
    # (quantum-reviewer 8ef21cb0), else replay would see it before live did
    add = chg[COLS].copy(); add['known_at'] = pd.to_datetime(add.known_at, utc=True).where(pd.to_datetime(add.known_at, utc=True) > NOW, NOW)
    add['known_at'] = pd.to_datetime(add.known_at, utc=True).astype('datetime64[us, UTC]')
    cl = gone[['date', 'phase']].assign(start_ns=pd.NA, end_ns=pd.NA, session_type='CLOSED', known_at=NOW,
                                        source=f'{SRC_REG}: session no longer listed', source_rows_sha256=sha)
    cl['start_ns'] = cl.start_ns.astype('Int64'); cl['end_ns'] = cl.end_ns.astype('Int64')
    cl['known_at'] = pd.to_datetime(cl.known_at, utc=True).astype('datetime64[us, UTC]')
    o = pd.concat([old, add, cl[COLS]], ignore_index=True)
    print('append-only: kept', len(old), 'changed', len(add), 'closed', len(cl))
else:
    o = new
o = o.sort_values(['date', 'start_ns', 'known_at'], na_position='last').reset_index(drop=True)
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
r = o[o.phase == 'regular'].rename(columns={'start_ns': 'open_ns', 'end_ns': 'close_ns'})[['date', 'open_ns', 'close_ns', 'session_type', 'known_at', 'source_rows_sha256']].reset_index(drop=True)
r.to_parquet(OUT_RTH + '.part', index=False); os.replace(OUT_RTH + '.part', OUT_RTH)
print('sessions', int(((o.phase == 'regular') & (o.session_type != 'CLOSED')).sum()), 'rows', len(o), o.phase.value_counts().to_dict(), o.date.min(), o.date.max(), 'exchange_calendars', XC_PIN)
