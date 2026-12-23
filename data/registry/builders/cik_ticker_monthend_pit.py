#!/usr/bin/env python3
"""cik_ticker_monthend_pit_v1: point-in-time cik<->ticker map from the vendor's month-end listing snapshots (navigator 12-06 d2d5aa61/93b6882d, plan:P18).

Rows: (snap, ticker, cik, composite_figi, active, delisted_utc) from ticker_snapshots_monthend where the vendor sent a cik (cik null, cik_basis
'rejected' when the CIK gate rejected it and recovery found none),
plus CS names with a bar in the snap month but absent from the snap, filled from the nearest EARLIER snap
(builders/monthend_fill.py, available_basis 'filled_earlier_snap'; navigator-8 617ed74f, plan:P20),
then tickers still missing backfilled from the nearest LATER snap when the bar run is unbroken and that cik is operating by the snap
(monthend_fill.fill_next, available_basis 'backfill_next_snap'; quantum-data 153adaff, massive/p13a).
available_at:
  snaps backfilled before fetched_at existed (fetched_at NaT, every snap through 2026-10-31, file mtime 11-02) -> MODELLED snap+1d 00:00 ET
      (available_basis 'modelled_snap+1d'): the vendor's /v3/reference/tickers?date=<snap> is taken as the record of that date.
  snaps fetched live (fetched_at set) -> the source available_at = max(snap+1d 00:00 ET, fetched_at) (available_basis 'fetched').
  filled rows -> the available_at of the snap they are filled into.
then the reviewed (ticker, cik) decisions of cik_ticker_holder_reviewed_v1 (cik_basis 'reviewed_holder', cik_vendor = the cik before them), and
vendor_type / vendor_fund_name from that month's own snapshot row (builders/cik_holder_review.py; quantum-data 20ddd10c).
Replay join for a filing at t: latest snap with available_at <= t for that cik. Month-end sampling: a mid-month ticker change is seen late, never early.
"""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from monthend_fill import R, SNAP, SUPP, load_snaps, fill, fill_next
import cik_recover
from cik_holder_review import apply_holders, add_vendor_type, gate_reviewed
HOLD = os.environ.get('CIK_HOLDERS') or R + '/data/refdata/cik_ticker_holder_reviewed_v1.parquet'   # reviewed (ticker, cik) decisions
holders = pd.read_parquet(HOLD); assert len(holders) and holders.action.isin(['keep', 'move', 'blank', 'fill', 'add']).all(), HOLD   # read first: a missing table stops the build
O = os.environ.get('OUT') or R + '/data/refdata/cik_ticker_monthend_pit_v1.parquet'   # OUT: a staging path, published on sign
d = load_snaps()
f, rest = fill(d)
f = pd.concat([f, fill_next(d, rest)], ignore_index=True)   # later-snap backfill for tickers no earlier snap covers (p13a)
f['delisted_utc'] = None   # filled rows come from an earlier ACTIVE snap; the vendor carried no row for this snap
# A vendor cik the gate rejected and recovery could not replace is KEPT with cik null, cik_basis 'rejected' (quantum-data 12-10 32b80f6a:
# vendor cik 19481 on XLB/XLP/... rows; FIGI identity downstream reads composite_figi from this store). Rows the vendor sent with no cik stay out.
rej = d.cik_gated & ~(d.cik.notna() & (d.cik.astype(str).str.len() > 0))
d.loc[rej, 'cik'] = None; d.loc[rej, 'cik_basis'] = 'rejected'
d = d[(d.cik.notna() & (d.cik.astype(str).str.len() > 0)) | rej]
cols = ['snap', 'ticker', 'cik', 'cik_basis', 'composite_figi', 'active_flag', 'delisted_utc', 'available_at', 'available_basis']
d = pd.concat([d[cols], f[cols]], ignore_index=True).rename(columns={'active_flag': 'active'})
d['snap'] = d.snap.dt.date
d = apply_holders(d, holders)
_f = pd.read_parquet(cik_recover.O + 'sec_first_filing.parquet'); gate_reviewed(d, _f.assign(operating=cik_recover.operating_from(_f))); del _f
_c = ['snap', 'ticker', 'type', 'name']; _s = pd.concat([pd.read_parquet(p, columns=_c) for p in (SNAP, SUPP)], ignore_index=True)
_s['snap'] = _s.snap.astype(str).str[:10]; d = add_vendor_type(d, _s.drop_duplicates(['snap', 'ticker'], keep='first')); del _s   # the listing itself wins over the supplement
# delisted_utc (quantum-data p1ei 12-10): the vendor's delist date on the same (snap, ticker) row; 0 rows later than snap+1d (no look-ahead).
d['delisted_utc'] = pd.to_datetime(d.delisted_utc, utc=True).astype('datetime64[ns, UTC]')
assert not (d.delisted_utc > pd.to_datetime(d.available_at, utc=True)).any(), 'delisted_utc after available_at'
d = d.sort_values(['snap', 'cik', 'ticker']).reset_index(drop=True)
assert not d.duplicated(['snap', 'ticker']).any()
d.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('cik_ticker_monthend_pit_v1 rows', len(d), 'snaps', d.snap.nunique(), d.available_basis.value_counts().to_dict(), d.cik_basis.value_counts(dropna=False).to_dict())
