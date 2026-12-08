#!/usr/bin/env python3
"""edgar_filing_2019_now lane (massive/pa0, plan:P2; tradedesk/p1i2). Append-only version log of mind's daily EDGAR export
/mnt/overflow/tradedesk/fun-model/data/mind/edgar_filing_2019_now.parquet (mind scripts/export-fun-model-edgar.py, server5 cron
14:30 ET weekdays, write .tmp + os.replace) -> /mnt/overflow/massive/edgar_filing_2019_now/edgar_filing_2019_now.parquet.
One row per (accession, content version): a version is new when any source column changes (mind fills empty items/tickers after
first export). Columns: the source's, with its `available_at` (EDGAR acceptance / filing-day rule) renamed filing_available_at,
plus
  row_hash      pandas hash of all source columns except exported_at (native dtypes)
  landed_at     when this version became readable in the SOURCE file:
                  observed  = the source file's mtime (+1 s rename guard) of the first export in which this lane saw it;
                  modelled  = exported_at + 300 s, for versions already present at the first lane build (12-06). Why: mind stamps
                              exported_at = now() BEFORE write_table + os.replace, so exported_at is EARLY by the write time
                              (measured 12-04: exported_at 19:42:44.9Z, file mtime 19:43:01.8Z = 16.9 s); 300 s = ~18x that.
  landed_basis  'observed' | 'modelled'
  available_at  max(landed_at, exported_at, landed_available_at): the instant a reader of this lane's source could see the version.
SEC "as filed" stamps (12-06, navigator eb6d5eee plan:P18; copied from sec_filing_events_v2's rule, builders/sec_filing_events.py):
  sec_accepted_at          EDGAR acceptance: accepted_at, else filed_at where filed_at_precision='second' (equal to accepted_at on all
                           12,042 rows carrying both, measured 12-06). NULL for date-only rows.
  available_at_filed_2359  fallback when sec_accepted_at is null: filed date 23:59 ET; EFFECT: filed date + 2 business days 02:00 ET.
  Registry avail_col = [sec_accepted_at, available_at_filed_2359] (first non-null), minute cadence, exactly as sec_filing_events_v2.
  Both are recomputed over the whole lane on every run (deterministic functions of SEC fields; not in row_hash).
_landing.tsv logs each run: run_utc, source_mtime_utc, source_rows, new_versions. Refuses a source that moved mid-read."""
import os, sys, time, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
SRC = os.environ.get('EDGAR_SRC', '/mnt/overflow/tradedesk/fun-model/data/mind/edgar_filing_2019_now.parquet')
OUTD = os.environ.get('EDGAR_LANE_DIR', '/mnt/overflow/massive/edgar_filing_2019_now')
OUT = os.path.join(OUTD, 'edgar_filing_2019_now.parquet'); LOG = os.path.join(OUTD, '_landing.tsv')
GUARD = pd.Timedelta(seconds=300)
m1 = os.stat(SRC).st_mtime; src = pd.read_parquet(SRC); m2 = os.stat(SRC).st_mtime
if m1 != m2: sys.exit(f'source rewritten mid-read ({m1} -> {m2}); next run')
mt = pd.Timestamp(m1, unit='s', tz='UTC')
if os.environ.get('EDGAR_SAMPLE'): src = src.sample(int(os.environ['EDGAR_SAMPLE']), random_state=1)
src = src.rename(columns={'available_at': 'filing_available_at'})
hcols = sorted(c for c in src.columns if c != 'exported_at')
src['row_hash'] = pd.util.hash_pandas_object(src[hcols], index=False).astype('uint64')
os.makedirs(OUTD, exist_ok=True)
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
first = old is None
if old is None:
    new = src.copy()
    latest = new.exported_at >= new.exported_at.max() - pd.Timedelta(seconds=1)   # the batch written by the export whose mtime we see
    new['landed_at'] = (new.exported_at + GUARD).where(~latest, mt + pd.Timedelta(seconds=1))
    new['landed_basis'] = pd.Series('modelled', index=new.index).where(~latest, 'observed')
else:
    k = src[['accession', 'row_hash']].merge(old[['accession', 'row_hash']].drop_duplicates(), how='left', indicator=True)   # vectorised anti-join (12-07: the 6.4M-tuple set OOM-killed the pod at 8Gi)
    new = src[(k['_merge'] == 'left_only').to_numpy()].copy(); del k
    new['landed_at'] = mt + pd.Timedelta(seconds=1); new['landed_basis'] = 'observed'
new['available_at'] = new[['landed_at', 'exported_at', 'landed_available_at']].max(axis=1)
z = new if first else pd.concat([old, new], ignore_index=True)
n_src = len(src); del src, old
z = z.sort_values(['available_at', 'accession'], kind='stable').reset_index(drop=True)
def sec_stamps(z):
    acc = z.accepted_at.where(z.accepted_at.notna(), z.filed_at.where(z.filed_at_precision == 'second'))
    fd = z.filed_at.dt.tz_convert('America/New_York').dt.tz_localize(None).dt.normalize()
    fb = fd + pd.Timedelta(hours=23, minutes=59); ef = z.form_type == 'EFFECT'
    fb[ef] = fd[ef] + pd.offsets.BDay(2) + pd.Timedelta(hours=2)
    z['sec_accepted_at'] = acc
    z['available_at_filed_2359'] = fb.dt.tz_localize('America/New_York', nonexistent='shift_forward').dt.tz_convert('UTC')
    return z
stale = 'sec_accepted_at' not in pq.read_schema(OUT).names if os.path.exists(OUT) else False
z = sec_stamps(z)
if len(new) or first or stale:
    z.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT); os.utime(OUT, None)
run = pd.Timestamp.now(tz='UTC').isoformat(timespec='seconds')
newlog = not os.path.exists(LOG)
with open(LOG, 'a') as f:
    if newlog: f.write('run_utc\tsource_mtime_utc\tsource_rows\tnew_versions\n')
    f.write(f'{run}\t{mt.isoformat()}\t{n_src}\t{len(new)}\n')
print(f'edgar_filing_2019_now: +{len(new)} versions, total {len(z)} (source {n_src} rows, mtime {mt.isoformat()})')
