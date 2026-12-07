#!/usr/bin/env python3
"""cik_ticker_monthend_pit_v1: point-in-time cik<->ticker map from the vendor's month-end listing snapshots (navigator 12-06 d2d5aa61/93b6882d, plan:P18).

Rows: (snap, ticker, cik, composite_figi, active) from ticker_snapshots_monthend where cik is present,
plus CS names with a bar in the snap month but absent from the snap, filled from the nearest EARLIER snap
(builders/monthend_fill.py, available_basis 'filled_earlier_snap'; navigator-8 617ed74f, plan:P20).
available_at:
  snaps backfilled before fetched_at existed (fetched_at NaT, every snap through 2026-10-31, file mtime 11-02) -> MODELLED snap+1d 00:00 ET
      (available_basis 'modelled_snap+1d'): the vendor's /v3/reference/tickers?date=<snap> is taken as the record of that date.
  snaps fetched live (fetched_at set) -> the source available_at = max(snap+1d 00:00 ET, fetched_at) (available_basis 'fetched').
  filled rows -> the available_at of the snap they are filled into.
Replay join for a filing at t: latest snap with available_at <= t for that cik. Month-end sampling: a mid-month ticker change is seen late, never early.
"""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from monthend_fill import R, load_snaps, fill
O = R + '/data/refdata/cik_ticker_monthend_pit_v1.parquet'
d = load_snaps()
f, _ = fill(d)
d = d[d.cik.notna() & (d.cik.astype(str).str.len() > 0)]
cols = ['snap', 'ticker', 'cik', 'cik_basis', 'composite_figi', 'active_flag', 'available_at', 'available_basis']
d = pd.concat([d[cols], f[cols]], ignore_index=True).rename(columns={'active_flag': 'active'})
d['snap'] = d.snap.dt.date
d = d.sort_values(['snap', 'cik', 'ticker']).reset_index(drop=True)
assert not d.duplicated(['snap', 'ticker']).any()
d.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('cik_ticker_monthend_pit_v1 rows', len(d), 'snaps', d.snap.nunique(), d.available_basis.value_counts().to_dict(), d.cik_basis.value_counts(dropna=False).to_dict())
