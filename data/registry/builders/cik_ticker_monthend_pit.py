#!/usr/bin/env python3
"""cik_ticker_monthend_pit_v1: point-in-time cik<->ticker map from the vendor's month-end listing snapshots (navigator 12-06 d2d5aa61/93b6882d, plan:P18).

Rows: (snap, ticker, cik, composite_figi, active) from ticker_snapshots_monthend where cik is present.
available_at:
  snaps backfilled before fetched_at existed (fetched_at NaT, every snap through 2026-10-31, file mtime 11-02) -> MODELLED snap+1d 00:00 ET
      (available_basis 'modelled_snap+1d'): the vendor's /v3/reference/tickers?date=<snap> is taken as the record of that date.
  snaps fetched live (fetched_at set) -> the source available_at = max(snap+1d 00:00 ET, fetched_at) (available_basis 'fetched').
Replay join for a filing at t: latest snap with available_at <= t for that cik. Month-end sampling: a mid-month ticker change is seen late, never early.
"""
import os, pandas as pd
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
S = R + '/data/refdata/ticker_snapshots_monthend.parquet'
O = R + '/data/refdata/cik_ticker_monthend_pit_v1.parquet'
d = pd.read_parquet(S, columns=['snap', 'ticker', 'cik', 'composite_figi', 'active_flag', 'fetched_at', 'available_at'])
d = d[d.cik.notna() & (d.cik.astype(str).str.len() > 0)].copy()
d['snap'] = pd.to_datetime(d.snap)
mod = (d.snap + pd.Timedelta(days=1)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
fetched = d.fetched_at.notna()
d['available_at'] = mod.where(~fetched, pd.to_datetime(d.available_at, utc=True))
d['available_basis'] = 'modelled_snap+1d'
d.loc[fetched, 'available_basis'] = 'fetched'
d = d.rename(columns={'active_flag': 'active'}).drop(columns=['fetched_at'])
d['snap'] = d.snap.dt.date
d = d.sort_values(['snap', 'cik', 'ticker']).reset_index(drop=True)
assert not d.duplicated(['snap', 'ticker']).any()
d.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('cik_ticker_monthend_pit_v1 rows', len(d), 'snaps', d.snap.nunique(), d.available_basis.value_counts().to_dict())
