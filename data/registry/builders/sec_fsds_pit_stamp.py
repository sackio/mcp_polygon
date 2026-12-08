#!/usr/bin/env python3
"""sec_fsds_pit availability columns (12-08, book taxonomy, massive/p0iu; quantum-reviewer refused registering it while `accepted` is naive ET).
Appends to refdata/sec_fsds_pit.parquet, in place, two columns (existing columns untouched):
  accepted_utc      `accepted` (EDGAR acceptance, naive America/New_York, rounded to the minute) as UTC; a nonexistent DST minute shifts
                    forward, an ambiguous one takes EDT (the earlier instant; available_at_utc adds 60 s and covers it).
  available_at_utc  EDGAR dissemination of accepted_utc: the acceptance itself + 60 s on an SEC business day before 17:30 ET (FSDS `accepted`
                    is rounded to the minute, so the raw stamp can precede the real acceptance by up to 29 s: quantum-reviewer@30d5604
                    measured 92,652 of 214,430 filings early by 1-29 s), else 06:00 ET of the
                    next SEC business day (weekends + US federal holidays). Same rule as quantum-feed fundamentals_asfiled.disseminated
                    (quantum-feed@83859be06, quantum-reviewer recomputed it for fundamentals_pit_v1 12-08).
Refuses to install if any available_at_utc < accepted_utc or is null. Streams one row group at a time. Idempotent (recomputes both).
Usage: sec_fsds_pit_stamp.py [path]   (last line 'stamped')."""
import sys, os, datetime as dt, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
from pandas.tseries.holiday import USFederalHolidayCalendar
P = sys.argv[1] if len(sys.argv) > 1 else '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_fsds_pit.parquet'
ET = 'America/New_York'
FED = set(USFederalHolidayCalendar().holidays('1990-01-01', '2040-12-31').date)
def bday(d): return d.weekday() < 5 and d not in FED
def dissem(t):   # t: tz-aware UTC Timestamp
    e = t.tz_convert(ET)
    if bday(e.date()) and e.time() < dt.time(17, 30): return t + pd.Timedelta(seconds=60)
    d = e.date() + dt.timedelta(days=1)
    while not bday(d): d += dt.timedelta(days=1)
    return pd.Timestamp(dt.datetime.combine(d, dt.time(6, 0)), tz=ET).tz_convert('UTC')
f = pq.ParquetFile(P); base = [c for c in f.schema_arrow.names if c not in ('accepted_utc', 'available_at_utc')]
TS = pa.timestamp('us', tz='UTC')
w = None; n = 0; first = None
for g in range(f.metadata.num_row_groups):
    t = f.read_row_group(g, columns=base); acc = t['accepted'].to_pandas()
    au = acc.dt.tz_localize(ET, ambiguous=True, nonexistent='shift_forward').dt.tz_convert('UTC')
    u = {x: dissem(x) for x in au.dropna().unique()}
    av = au.map(u)
    assert au.notna().all() and av.notna().all() and (av >= au).all(), f'row group {g}: null or available before acceptance'
    t = t.append_column('accepted_utc', pa.array(au.dt.tz_convert('UTC').astype('datetime64[us, UTC]'), TS))
    t = t.append_column('available_at_utc', pa.array(av.astype('datetime64[us, UTC]'), TS))
    m = av.min(); first = m if first is None or m < first else first
    if w is None: w = pq.ParquetWriter(P + '.part', t.schema, compression='zstd')
    w.write_table(t); n += t.num_rows
w.close()
assert n == f.metadata.num_rows, (n, f.metadata.num_rows)
os.replace(P + '.part', P)
print('stamped', n, 'rows; first available_at_utc', first)
