#!/usr/bin/env python3
"""us_equity_rth_sessions_v1: the US equity (XNYS) RTH session table the engine loads (QFD_RTH_BOUNDS_CSV, default
quantum-feed crates/qf-data/pipeline/reference/nyse-rth-session-bounds.csv), as a registered dataset (quantum-navigator d8dadf93,
Ben #quantum-navigator 12-07 01:47Z/01:49Z, plan:P20). One row per session: date, open_ns, close_ns, session_type, known_at.
known_at (published ahead): Jan 1 00:00 ET of the year BEFORE the session (NYSE publishes its holiday and early-close calendar
years ahead). Rows are VERSIONS, latest_per [date]: each UNSCHEDULED closure (UNSCHED) has a v1 row (FULL, 09:30-16:00 ET, known
Jan 1 of the prior year, as scheduled) and a v2 row (session_type CLOSED, open/close null, known at the closure's announcement),
so a replay before the announcement still counts the day as a session. Source rows and the CSV's rows_sha256 are carried verbatim.
Usage: us_equity_rth_sessions.py  (last line 'sessions')."""
import os, json, pandas as pd
SRC = os.environ.get('QFD_RTH_BOUNDS_CSV', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline/reference/nyse-rth-session-bounds.csv')
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata', 'us_equity_rth_sessions_v1.parquet')
ET = 'America/New_York'
# unscheduled full-day closures inside the table's window: closure date -> announcement (ET)
UNSCHED = {'2004-06-11': '2004-06-06 18:00', '2007-01-02': '2006-12-27 18:00', '2012-10-29': '2012-10-28 16:00',
           '2012-10-30': '2012-10-29 16:00', '2018-12-05': '2018-12-01 18:00', '2025-01-09': '2024-12-23 18:00'}
d = pd.read_csv(SRC, dtype={'date': str})
d = d.rename(columns={'open_ns_utc': 'open_ns', 'close_ns_utc': 'close_ns'})
day = pd.to_datetime(d.date)
k = pd.to_datetime((day.dt.year - 1).astype(str) + '-01-01').dt.tz_localize(ET)
assert not set(UNSCHED) & set(d.date), 'an unscheduled-closure date is in the session table'
d['known_at'] = k.dt.tz_convert('UTC')
add = []
for cd, ann in UNSCHED.items():
    o = pd.Timestamp(cd + ' 09:30', tz=ET); c = pd.Timestamp(cd + ' 16:00', tz=ET); k1 = pd.Timestamp(f'{o.year - 1}-01-01', tz=ET).tz_convert('UTC')
    add.append({'date': cd, 'open_ns': o.value, 'close_ns': c.value, 'session_type': 'FULL', 'known_at': k1})
    add.append({'date': cd, 'open_ns': None, 'close_ns': None, 'session_type': 'CLOSED', 'known_at': pd.Timestamp(ann, tz=ET).tz_convert('UTC')})
d = pd.concat([d, pd.DataFrame(add)], ignore_index=True).sort_values(['date', 'known_at']).reset_index(drop=True)
d['open_ns'] = d.open_ns.astype('Int64'); d['close_ns'] = d.close_ns.astype('Int64')
d['known_at'] = pd.to_datetime(d.known_at, utc=True).astype('datetime64[us, UTC]')
d['source_rows_sha256'] = json.load(open(SRC.replace('.csv', '.meta.json')))['rows_sha256']
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('sessions', int((d.session_type != 'CLOSED').sum()), 'rows', len(d), d.date.min(), d.date.max(), 'unscheduled closures', len(UNSCHED))
