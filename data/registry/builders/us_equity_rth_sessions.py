#!/usr/bin/env python3
"""us_equity_session_phases_v1 (+ us_equity_rth_sessions_v1): US equity trading phases per session, as registered datasets (quantum-navigator d8dadf93 +
0f28c0f7; Ben #quantum-navigator 12-07 01:47Z/01:49Z: no hard-coded phases in the engine; plan:P20).
One row per (date, phase): phase in overnight|pre|regular|post, start_ns/end_ns (UTC ns), session_type, known_at, source.
  regular   XNYS RTH open/close from the engine table QFD_RTH_BOUNDS_CSV (quantum-feed reference/nyse-rth-session-bounds.csv,
            exchange_calendars XNYS verified; half days close 13:00 ET). source_rows_sha256 carried.
  pre       04:00 ET -> regular open (SIP/Nasdaq/NYSE Arca extended hours).
  post      regular close -> 20:00 ET (half day: 13:00 -> 17:00 ET) (SIP/Nasdaq/NYSE Arca extended hours).
  overnight 20:00 ET of the calendar day before -> 04:00 ET (Blue Ocean ATS overnight session, launched 2021; rows only from
            OVERNIGHT_FROM). INFERRED from venue rules, not per-date measured; Alpaca's clock/calendar expose no overnight phase.
known_at (published ahead, MODELLED): Jan 1 00:00 ET of the year before the session. Rows are VERSIONS (latest_per [date, phase]):
each UNSCHEDULED closure has v1 rows (as scheduled, known Jan 1 of the prior year) and v2 rows session_type CLOSED (start/end null)
known at the announcement, so a replay before it still sees the day as scheduled.
Writes TWO files: us_equity_session_phases_v1.parquet (the per-phase rows above) and us_equity_rth_sessions_v1.parquet (its
ORIGINAL shape, kept stable for readers: date, open_ns, close_ns, session_type, known_at, source_rows_sha256 = the regular-phase
rows). A schema change ships under a new name, never under an existing one (tradedesk-109 9f883246).
Usage: us_equity_rth_sessions.py  (last line 'sessions')."""
import os, json, pandas as pd
SRC = os.environ.get('QFD_RTH_BOUNDS_CSV', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline/reference/nyse-rth-session-bounds.csv')
RD = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata')
OUT = os.path.join(RD, 'us_equity_session_phases_v1.parquet'); OUT_RTH = os.path.join(RD, 'us_equity_rth_sessions_v1.parquet')
ET = 'America/New_York'; OVERNIGHT_FROM = '2021-02-01'
# known_at = the exchange's own closure notice, end of that ET day where the hour is not stated (late, never early). Audit 12-07
# (quantum-reviewer d412953): 2004-06-11 Reagan: SEC/NYSE notices dated 2004-06-07 (sec.gov/news/press/2004-77.htm);
# 2007-01-02 Ford: NYSE notice dated 2006-12-29 (Nasdaq 12-28; mondovisione NYSE Group release); 2012-10-29/30 Sandy: NYSE
# announcements 10-28 and 10-29 evenings; 2018-12-05 Bush: ICE/NYSE release 2018-12-01 (ir.theice.com); 2025-01-09 Carter:
# ICE/NYSE release 2024-12-30 (ir.theice.com, Bloomberg 2024-12-30); Carter died 2024-12-29.
UNSCHED = {'2004-06-11': '2004-06-07 23:59', '2007-01-02': '2006-12-29 23:59', '2012-10-29': '2012-10-28 23:59',
           '2012-10-30': '2012-10-29 23:59', '2018-12-05': '2018-12-01 23:59', '2025-01-09': '2024-12-30 23:59'}
SRC_REG = 'nyse-rth-session-bounds.csv (exchange_calendars XNYS 4.13.2)'
SRC_EXT = 'SIP/Nasdaq/NYSE Arca extended hours 04:00-09:30 and close-20:00 ET (half day post to 17:00)'
SRC_ON = 'Blue Ocean ATS overnight 20:00-04:00 ET (INFERRED venue rule)'
sha = json.load(open(SRC.replace('.csv', '.meta.json')))['rows_sha256']
d = pd.read_csv(SRC, dtype={'date': str})
assert not set(UNSCHED) & set(d.date), 'an unscheduled-closure date is in the session table'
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
    known = pd.Timestamp(f'{int(r.date[:4]) - 1}-01-01', tz=ET).tz_convert('UTC')
    for x in phases(r.date, int(r.open_ns_utc), int(r.close_ns_utc), r.session_type != 'FULL', known): x['session_type'] = r.session_type; rows.append(x)
for cd, ann in UNSCHED.items():
    known = pd.Timestamp(f'{int(cd[:4]) - 1}-01-01', tz=ET).tz_convert('UTC')
    v1 = phases(cd, ts(cd, '09:30'), ts(cd, '16:00'), False, known)
    for x in v1: x['session_type'] = 'FULL'; rows.append(x)
    for x in v1: rows.append(dict(x, start_ns=None, end_ns=None, session_type='CLOSED', known_at=pd.Timestamp(ann, tz=ET).tz_convert('UTC'), source='unscheduled closure announcement'))
o = pd.DataFrame(rows).sort_values(['date', 'start_ns', 'known_at'], na_position='last').reset_index(drop=True)
o['start_ns'] = o.start_ns.astype('Int64'); o['end_ns'] = o.end_ns.astype('Int64')
o['known_at'] = pd.to_datetime(o.known_at, utc=True).astype('datetime64[us, UTC]'); o['source_rows_sha256'] = sha
o = o[['date', 'phase', 'start_ns', 'end_ns', 'session_type', 'known_at', 'source', 'source_rows_sha256']]
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
r = o[o.phase == 'regular'].rename(columns={'start_ns': 'open_ns', 'end_ns': 'close_ns'})[['date', 'open_ns', 'close_ns', 'session_type', 'known_at', 'source_rows_sha256']].reset_index(drop=True)
r.to_parquet(OUT_RTH + '.part', index=False); os.replace(OUT_RTH + '.part', OUT_RTH)
print('sessions', int(((o.phase == 'regular') & (o.session_type != 'CLOSED')).sum()), 'rows', len(o), o.phase.value_counts().to_dict(), o.date.min(), o.date.max())
