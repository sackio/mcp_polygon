"""benzinga_earnings_full first_seen_utc (massive 12-06, quantum-lab ask; plan:P18).
Adds to data/refdata/benzinga_earnings_full.parquet (in place, after the nightly fetch, run from derive.py):
  first_seen_utc  = capture_at of the FIRST 3h capture of _snapshots/benzinga_earnings_full in which this benzinga_id's
                    actual_eps (or actual_revenue) is non-null, AND an earlier capture
                    held it unreported (so the arrival is bracketed; reported-at-first-capture rows stay NULL). Observed, upper-bounded by the capture cadence. NULL for
                    rows never seen reported in a capture (all pre-2026-11-15 history, and unreported rows).
  actual_avail_at = first_seen_utc where present (avail_basis 'capture'), else min(last_updated + 52,500 s, event + 193 h)
                    (avail_basis 'min(lu,event+lag)', MODELLED; quantum-lab 12-06 ask 053d0964). Event = date+time ET, a missing
                    time = 23:59:59. Measured on the 712 capture-era rows: combined leak 7 (0.98%), all from the event leg; the
                    event leg alone fit <11-26 / tested >=11-26 leaked 0/107 at 192.9 h. Re-fit L at 2,000+ captured events.
                    History values are the vendor's CURRENT value: 13/709 (1.8%) capture-era actual_eps changed after first_seen.
field_avail for actual_*/surprise keys on actual_avail_at (no avail_offset_s)."""
import os, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S = R + '_snapshots/benzinga_earnings_full/'
F = os.environ.get('IN', R + 'benzinga_earnings_full.parquet'); OUT = os.environ.get('OUT', F)
LAG = pd.Timedelta(seconds=52500); EV_LAG = pd.Timedelta(hours=193)
cap = pd.read_csv(S + '_captures.tsv', sep='\t'); cap['capture_at'] = pd.to_datetime(cap.capture_at, utc=True)
d0 = (cap.capture_at.min().tz_convert('America/New_York') - pd.Timedelta(days=7)).strftime('%Y-%m-%d')
fs, pend = {}, set()   # pend: ids seen UNREPORTED in an earlier capture -- only those bracket the arrival
for _, r in cap.sort_values('capture_at').iterrows():
    t = pq.read_table(S + r.file, columns=['benzinga_id', 'actual_eps', 'actual_revenue'], filters=[('date', '>=', d0)]).to_pandas()
    rep = t.actual_eps.notna() | t.actual_revenue.notna()
    for b in t.benzinga_id[rep]:
        if b in pend and b not in fs: fs[b] = r.capture_at
    pend.update(t.benzinga_id[~rep])
t = pq.read_table(F)
df = t.select(['benzinga_id', 'last_updated', 'date', 'time']).to_pandas()
f = df.benzinga_id.map(fs); f = pd.to_datetime(f, utc=True)
lu = pd.to_datetime(df.last_updated, utc=True, errors='coerce')
tm = df.time.where(df.time.notna() & (df.time.astype(str).str.len() >= 5), '23:59:59').astype(str)
ev = pd.to_datetime(df.date.astype(str) + ' ' + tm, errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
mod = pd.concat([lu + LAG, ev + EV_LAG], axis=1).min(axis=1)   # skipna: either leg alone if the other is missing
av = f.where(f.notna(), mod)
basis = pd.Series('min(lu,event+lag)', index=df.index).where(f.isna(), 'capture')
for c in ('first_seen_utc', 'actual_avail_at', 'avail_basis'):
    if c in t.column_names: t = t.drop([c])
t = t.append_column('first_seen_utc', pa.array(f, type=pa.timestamp('ns', tz='UTC')))
t = t.append_column('actual_avail_at', pa.array(av, type=pa.timestamp('ns', tz='UTC')))
t = t.append_column('avail_basis', pa.array(basis.astype(str)))
tmp = OUT + '.tmp'; pq.write_table(t, tmp); os.replace(tmp, OUT)
print('rows', t.num_rows, '| first_seen non-null', int(f.notna().sum()), '| ids seen reported in captures', len(fs))
