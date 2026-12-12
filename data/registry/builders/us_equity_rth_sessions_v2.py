#!/usr/bin/env python3
"""us_equity_rth_sessions_v2: the US equity session calendar with every calendar field as DATA, one column each, as-of each date
(quantum-navigator ASSIGNs 12-10 aca47581 + a6517b1a item 1, Ben #quantum-navigator 12:36 ET, memo 8adf009b: world facts come from a
store, qf-library never embeds them; plan:P20). One row per (date, version); dates = every XNYS session AND every weekday holiday.
  session_type   FULL | HALF_DAY | CLOSED (unscheduled closure, from its notice) | HOLIDAY (scheduled weekday holiday)
  holiday_name   exchange_calendars XNYS 4.13.2 holiday name (HOLIDAY rows) / the closure (CLOSED rows); null on sessions
  half_day       session_type == HALF_DAY (null on non-sessions)
  open_ns/close_ns  regular session UTC ns;  open_min/close_min  minutes after midnight America/New_York (570/960; 780 half day)
  pre_open_min / post_close_min  extended-hours phase start / end, minutes after midnight ET (240 / 1200; 1020 half day)
  tdow / tdtw   1-based place of the session in its Mon-Sun week / sessions left in that week after it (0 on the last)
  tdom / tdtm   the same for the calendar month;  tdoq / tdtq quarter;  tdoy / tdty year
tdo*/tdt* semantics equal qf-library stats::window calendar_counts: NULL for a tdo* in the table's FIRST period and a tdt* in its
LAST period (that period is not held whole; refused, never guessed). Non-session rows carry null session fields.
SOURCE: us_equity_session_phases_v1 version history (regular/pre/post phases; builder us_equity_rth_sessions.py, exchange_calendars
XNYS pinned 4.13.2) + that package's holiday names (same pin; refuses on any other version).
known_at: for every distinct phases known_at T (the table start 2003-01-02 00:00 ET per Ben a9g, each unscheduled-closure notice,
each later append) the calendar visible at T (newest version per (date, phase) with known_at <= T) is recomputed, and a v2 row is
versioned for each date whose values changed, known_at = T. So the 2025-01-09 closure (notice 2024-12-30) re-versions its week,
month, quarter and year counts at the notice, never before. HOLIDAY rows are known from the table start (Ben a9g: the full table).
APPEND-ONLY: a pure function of that append-only history; the existing file must be an exact subset of the new derivation, else
REFUSED (nothing written is ever changed). Usage: us_equity_rth_sessions_v2.py   (last line 'sessions_v2')."""
import os, sys, hashlib, pandas as pd
import exchange_calendars as xcals
XC_PIN = '4.13.2'
if xcals.__version__ != XC_PIN:
    sys.exit(f'exchange_calendars {xcals.__version__} != pinned {XC_PIN}: refusing to build')
RD = os.environ.get('SESSIONS_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
SRC = os.path.join(os.environ.get('SESSIONS_SRC_DIR') or RD, 'us_equity_session_phases_v1.parquet')
OUT = os.path.join(RD, 'us_equity_rth_sessions_v2.parquet')
ET = 'America/New_York'
# unscheduled closures (CLOSED rows in phases v1, notices documented in us_equity_rth_sessions.py): the closure's name
UNSCHED_NAME = {'2004-06-11': 'National Day of Mourning (Ronald Reagan)', '2007-01-02': 'National Day of Mourning (Gerald Ford)',
                '2012-10-29': 'Hurricane Sandy', '2012-10-30': 'Hurricane Sandy',
                '2018-12-05': 'National Day of Mourning (George H. W. Bush)', '2025-01-09': 'National Day of Mourning (Jimmy Carter)'}
CNT = ['tdow', 'tdtw', 'tdom', 'tdtm', 'tdoq', 'tdtq', 'tdoy', 'tdty']
MINS = ['open_min', 'close_min', 'pre_open_min', 'post_close_min']
COLS = (['date', 'session_type', 'holiday_name', 'half_day', 'open_ns', 'close_ns'] + MINS + CNT + ['known_at', 'source_rows_sha256'])
V = [c for c in COLS if c not in ('date', 'known_at', 'source_rows_sha256')]
INTS = ['open_ns', 'close_ns'] + MINS + CNT


def counts(keys, from_start):
    """qf-library calendar_counts over one period key per session (sessions ascending)."""
    n = len(keys); out = [None] * n
    if from_start:
        first = 0
        for i in range(n):
            if i > 0 and keys[i] != keys[i - 1]: first = i
            if keys[i] != keys[0]: out[i] = i - first + 1
    else:
        last = n
        for i in range(n - 1, -1, -1):
            if i + 1 < n and keys[i] != keys[i + 1]: last = i + 1
            if keys[i] != keys[n - 1]: out[i] = last - i - 1
    return out


def et_min(ns):
    t = pd.to_datetime(pd.Series(ns, dtype='Int64').astype('float64'), utc=True).dt.tz_convert(ET)
    return (t.dt.hour * 60 + t.dt.minute).astype('Int64')


def derive(vis):
    """vis: the phases table as visible at T, newest version per (date, phase). One row per date, every field filled."""
    p = vis.pivot(index='date', columns='phase', values=['start_ns', 'end_ns'])
    reg = vis[vis.phase == 'regular'].set_index('date')
    v = pd.DataFrame(index=reg.index.sort_values())
    v['session_type'] = reg.session_type; v['source_rows_sha256'] = reg.source_rows_sha256
    live = v.session_type != 'CLOSED'
    v['open_ns'] = p[('start_ns', 'regular')].where(live).astype('Int64'); v['close_ns'] = p[('end_ns', 'regular')].where(live).astype('Int64')
    v['open_min'] = et_min(v.open_ns.values).values; v['close_min'] = et_min(v.close_ns.values).values
    v['pre_open_min'] = et_min(p[('start_ns', 'pre')].where(live).values).values
    v['post_close_min'] = et_min(p[('end_ns', 'post')].where(live).values).values
    v['half_day'] = (v.session_type == 'HALF_DAY').where(live, None)
    v['holiday_name'] = [(UNSCHED_NAME.get(d) or ADOPTED_NAME[d]) if t == 'CLOSED' else None for d, t in zip(v.index, v.session_type)]
    v.loc[(v.session_type == 'CLOSED') & v.index.isin(list(ADOPTED_NAME)), 'session_type'] = 'HOLIDAY'   # adopted holiday, from its notice
    s = v[live]; d = pd.to_datetime(s.index); iso = d.isocalendar()
    keys = {'w': (iso.year.astype(int) * 100 + iso.week.astype(int)).tolist(), 'm': (d.year * 100 + d.month).tolist(),
            'q': (d.year * 10 + (d.month - 1) // 3).tolist(), 'y': list(d.year)}
    for k, kk in keys.items():
        for pre, fs in (('tdo', True), ('tdt', False)):
            v[pre + k] = pd.Series(counts(kk, fs), index=s.index, dtype='Int64').reindex(v.index)
    return v.reset_index()


src = pd.read_parquet(SRC)
src['known_at'] = pd.to_datetime(src.known_at, utc=True)
src_sha = hashlib.sha256(open(SRC, 'rb').read()).hexdigest()
TABLE_KNOWN = src.known_at.min()
lo, hi = src.date.min(), src.date.max()
cal = xcals.get_calendar('XNYS', start=lo, end=hi)
names = cal.regular_holidays.holidays(lo, hi, return_name=True)
wk_non = pd.bdate_range(lo, hi).difference(cal.sessions)
hol = names[names.index.isin(wk_non)]
# holidays adopted after the table start (Juneteenth 2022+, us_equity_rth_sessions.py ADOPTED): phases v1 carries them as FULL from
# the table start and CLOSED from the notice; they version like a closure here, not as a HOLIDAY row from the table start
_ad = set(src[src.source.astype(str).str.startswith('holiday adopted')].date)
ADOPTED_NAME = {k.strftime('%Y-%m-%d'): v for k, v in hol.items() if k.strftime('%Y-%m-%d') in _ad}
hol = hol[~hol.index.strftime('%Y-%m-%d').isin(list(ADOPTED_NAME))]
miss = set(wk_non.strftime('%Y-%m-%d')) - set(hol.index.strftime('%Y-%m-%d')) - set(UNSCHED_NAME) - set(ADOPTED_NAME)
if miss: sys.exit(f'REFUSED: weekday non-sessions with no holiday name and no closure: {sorted(miss)}')
sha_rows = src.source_rows_sha256.iloc[0]
H = pd.DataFrame({'date': hol.index.strftime('%Y-%m-%d'), 'session_type': 'HOLIDAY', 'holiday_name': hol.values,
                  'known_at': TABLE_KNOWN, 'source_rows_sha256': sha_rows})
if set(H.date) & set(src.date): sys.exit('REFUSED: a holiday date is also a session date in phases v1')
rows, prev = [], {}
for T in sorted(src.known_at.unique()):
    vis = src[src.known_at <= T].sort_values('known_at').groupby(['date', 'phase'], as_index=False).last()
    for r in derive(vis).to_dict('records'):
        val = tuple(None if pd.isna(r.get(c)) else r.get(c) for c in V)
        if prev.get(r['date']) != val:
            prev[r['date']] = val; rows.append({**r, 'known_at': T})
new = pd.concat([pd.DataFrame(rows), H], ignore_index=True)
for c in INTS: new[c] = new[c].astype('Int64')
new['half_day'] = new.half_day.astype('boolean')
new['holiday_name'] = new.holiday_name.astype('object')
new['known_at'] = pd.to_datetime(new.known_at, utc=True).astype('datetime64[us, UTC]')
new = new[COLS].sort_values(['date', 'known_at']).reset_index(drop=True)
if os.path.exists(OUT) and len(sys.argv) > 1 and sys.argv[1] == 'adopt':
    # one-off (12-12): the source history was corrected (Juneteenth FULL until its 2021 notice), so the stored versions of those
    # dates AND of every session whose week/month/quarter/year counts they shift are rederived; rows the fix does not touch match
    old = pd.read_parquet(OUT)[COLS]; k = ['date', 'known_at']
    m = old.merge(new, on=k, how='outer', indicator=True)
    print('adopt: stored', len(old), 'rederived', len(new), 'rows only in old', int((m._merge == 'left_only').sum()),
          'only in new', int((m._merge == 'right_only').sum()), 'dates touched', m[m._merge != 'both'].date.nunique())
    o = new
elif os.path.exists(OUT):
    old = pd.read_parquet(OUT)[COLS]; k = ['date', 'known_at']

    m = old.merge(new, on=k, how='left', suffixes=('_o', ''), indicator=True)
    if (m._merge != 'both').any():
        sys.exit(f'REFUSED: {int((m._merge != "both").sum())} stored version rows are not in the new derivation (source history rewritten?)')
    for c in V + ['source_rows_sha256']:
        a, b = m[c + '_o'].astype('object'), m[c].astype('object')
        bad = ~((a == b) | (a.isna() & b.isna()))
        if bad.any(): sys.exit(f'REFUSED: column {c} differs on {int(bad.sum())} stored version rows (first {m[bad].date.iloc[0]})')
    add = new.merge(old[k], on=k, how='left', indicator=True); add = add[add._merge == 'left_only'][COLS]
    o = pd.concat([old, add], ignore_index=True).sort_values(['date', 'known_at']).reset_index(drop=True)
    print('append-only: kept', len(old), 'added', len(add))
else:
    o = new
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
lat = o.groupby('date').last()
print('sessions_v2 rows', len(o), 'dates', lat.shape[0], lat.session_type.value_counts().to_dict(), 'versions_at',
      sorted(str(t)[:16] for t in o.known_at.unique()), 'src_sha256', src_sha[:12], 'exchange_calendars', XC_PIN)
