#!/usr/bin/env python3
"""security_type_monthend_pit_v1: point-in-time security type per ticker at each vendor month-end snapshot (plan:P20; navigator-8 19259720/617ed74f, quantum-navigator 90d96b03).

Rows, key (snap, ticker):
  every ticker_snapshots_monthend row: type as the vendor gave it (NULL for many tickers before 2017-06), available_basis modelled_snap+1d | fetched;
  CS names with a bar in the snap month but absent from the snap, filled from the nearest EARLIER snap (monthend_fill.py), basis 'filled_earlier_snap';
  every other ticker with a bar in the snap month but no snap row: type NULL (no source states one; a literal 'unknown' read as a vendor value, quantum-library 2d59f3cd 12-10), basis 'bar_no_snap' (never silently dropped).
Each row is visible from its own snap (snap+1d 00:00 ET modelled, or the fetched time), never back-dated into the month.
Also writes data/registry/gens/stage-tsm/monthend_fill_report.tsv (filled + unfilled counts by year, unfilled CS-without-earlier-snap list).
"""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from monthend_fill import R, load_snaps, fill
O = os.environ.get('OUT') or R + '/data/refdata/security_type_monthend_pit_v1.parquet'   # OUT: a staging path, published on sign
d = load_snaps()
f, rest = fill(d)
rest = rest.assign(type=None, cik=None, cik_basis=None, active_flag=None, available_basis='bar_no_snap')
cols = ['snap', 'ticker', 'type', 'cik', 'cik_basis', 'active_flag', 'available_at', 'available_basis']
o = pd.concat([d[cols], f[cols], rest[cols]], ignore_index=True).rename(columns={'active_flag': 'active'})
o['active'] = o.active.astype('boolean')
o['snap'] = o.snap.dt.date
o = o.sort_values(['snap', 'ticker']).reset_index(drop=True)
assert not o.duplicated(['snap', 'ticker']).any()
o.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('security_type_monthend_pit_v1 rows', len(o), 'snaps', o.snap.nunique(), o.available_basis.value_counts().to_dict())
