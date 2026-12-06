#!/usr/bin/env python3
"""ff6_monthly_usa_v1 + aqr6_monthly_usa_v1 (thread-tradedesk-109, massive/pc7): point-in-time monthly factor returns from the desk's
dated downloads /mnt/nas/data/code/tradedesk/projects/fundamentals/data/factors/ff6_aqr_m_YYYYMMDD.parquet (Ken French FF5+UMD+RF,
AQR BAB+QMJ; one wide row per month). Long output, one row per (factor, period, version):
  factor, period (YYYY-MM), period_end (date), value, available_at (UTC), superseded_at (UTC|null), basis
basis:
  captured  - the value first appeared in a dated file; available_at = that file's mtime. Exact.
  modelled  - the value was already present in the FIRST dated file (2026-10-05), so when it was first published is not observed.
              available_at = 00:00 America/New_York on the first day of period+2 months (release lag). Measured: 2026-09 was absent
              from the 10-24 file and present in the 10-31 file, i.e. published inside month+1; the +2 rule is later than every
              observed publication. CAVEAT: the vendor revises history (file hash changed 10-24 and 11-30 with no new month), so a
              modelled row carries the 10-05 revision of the value, not the first print.
A later file that changes a value supersedes the old version at its mtime. Read: available_at <= T < superseded_at (or null).
Run: python3 factor_monthly_pit.py"""
import glob, os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401
SRC = '/mnt/nas/data/code/tradedesk/projects/fundamentals/data/factors'
OUT = os.environ.get('FACTOR_PIT_OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata')
SETS = {'ff6_monthly_usa_v1': ['Mkt-RF', 'SMB', 'HML', 'RMW', 'CMA', 'UMD', 'RF'], 'aqr6_monthly_usa_v1': ['BAB', 'QMJ']}
files = sorted(glob.glob(f'{SRC}/ff6_aqr_m_[0-9]*.parquet'))
if not files:
    sys.exit('no source files')
cur, rows = {}, []          # (factor, period) -> open row index
for i, f in enumerate(files):
    ts = pd.Timestamp(os.stat(f).st_mtime, unit='s', tz='UTC')
    w = pd.read_parquet(f)
    w.index = w.index.astype(str)
    for fac in w.columns:
        for per, v in w[fac].dropna().items():
            k = (fac, per)
            j = cur.get(k)
            if j is not None and rows[j]['value'] == v:
                continue
            if j is not None:
                rows[j]['superseded_at'] = ts
            if i == 0:
                p = pd.Period(per, 'M')
                avail = (p + 2).start_time.tz_localize('America/New_York').tz_convert('UTC')
                basis = 'modelled'
            else:
                avail, basis = ts, 'captured'
            cur[k] = len(rows)
            rows.append(dict(factor=fac, period=per, period_end=pd.Period(per, 'M').end_time.date(), value=float(v),
                             available_at=avail, superseded_at=pd.NaT, basis=basis))
d = pd.DataFrame(rows)
d['superseded_at'] = pd.to_datetime(d['superseded_at'], utc=True)
bad = d[d.superseded_at.notna() & (d.superseded_at <= d.available_at)]
if len(bad):   # a modelled row superseded before its modelled release: start it at the supersede instead (never visible)
    sys.exit(f'{len(bad)} rows superseded before available_at; first: {bad.head(3).to_dict("records")}')
for name, cols in SETS.items():
    x = d[d.factor.isin(cols)].sort_values(['factor', 'period', 'available_at']).reset_index(drop=True)
    x.to_parquet(f'{OUT}/{name}.parquet', index=False)
    print(name, 'rows', len(x), 'factors', x.factor.nunique(), 'periods', x.period.min(), '..', x.period.max(),
          'versions>1', int((x.groupby(['factor', 'period']).size() > 1).sum()), 'basis', x.basis.value_counts().to_dict(),
          'files', len(files))
