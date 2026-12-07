#!/usr/bin/env python3
"""CIK gate + recovery for refdata/cik_ticker_map.parquet (navigator-8 12-07, plan:P20). Idempotent; run after every cik_ticker_map.py update.

The month-end history behind the map's first_snapshot is the vendor's back-dated snapshots: (0001744489, DIS) shows first_snapshot 2003-09-30
though that CIK became an operating registrant only on 2019-03-20. Same rule as the month-end lanes (quantum-navigator 12-07): a CIK is OPERATING
from min(first periodic report, first 8-A12B/12G/8-K12B/12G3) (cik_recover.operating_from). For each vendor (cik, ticker):
  - CIK never operating (13F filer, adviser, shell): the row is dropped;
  - first_snapshot before operating: first_snapshot := the first cik_ticker_monthend_pit_v1 snap of that pair on or after it (else the operating
    date); a pair whose last_snapshot is before it is dropped.
Recovered pairs from cik_ticker_monthend_pit_v1 (cik_basis unique | dominant, builders/cik_recover.py) are added as their own rows
(first/last snap, n_snapshots = month-ends) unless the pair is already in the map. cik_basis column: vendor | unique | dominant.
Build check: no vendor row whose CIK is not operating by its first_snapshot."""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from cik_recover import operating_from
D = os.environ.get('REFDATA') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
M = D + 'cik_ticker_map.parquet'; ME = D + 'cik_ticker_monthend_pit_v1.parquet'
EDGAR = os.environ.get('SEC_FIRST_FILING') or '/mnt/overflow/massive/sec_first_filing/sec_first_filing.parquet'


def main():
    m = pd.read_parquet(M); me = pd.read_parquet(ME, columns=['snap', 'ticker', 'cik', 'cik_basis', 'active'])
    me['snap'] = pd.to_datetime(me.snap)
    f = pd.read_parquet(EDGAR, columns=['cik', 'first_periodic_date', 'first_listing_date'])
    ff = dict(zip(f.cik, operating_from(f)))
    if 'cik_basis' not in m: m['cik_basis'] = 'vendor'
    m['cik_basis'] = m.cik_basis.fillna('vendor')
    x = pd.to_numeric(m.cik, errors='coerce').map(ff)
    never = (m.cik_basis == 'vendor') & x.isna()
    bad = (m.cik_basis == 'vendor') & x.notna() & (pd.to_datetime(m.first_snapshot) < x)
    late = bad & (pd.to_datetime(m.last_snapshot) < x)
    drop = never | late; bad = bad & ~late
    first_me = me[me.cik.notna()].groupby(['cik', 'ticker']).snap.min()
    for i in m.index[bad]:
        k = (m.at[i, 'cik'], m.at[i, 'ticker']); fm = first_me.get(k)
        m.at[i, 'first_snapshot'] = str((fm if fm is not None and fm >= x[i] else x[i]).date())
    m = m[~drop]
    r = me[me.cik_basis.isin(['unique', 'dominant'])].sort_values('snap')
    add = r.groupby(['cik', 'ticker']).agg(first_snapshot=('snap', 'min'), last_snapshot=('snap', 'max'), n_snapshots=('snap', 'size'),
                                           active_last=('active', 'last'), cik_basis=('cik_basis', 'last')).reset_index()
    add = add[~add.set_index(['cik', 'ticker']).index.isin(m.set_index(['cik', 'ticker']).index)]
    for c in ('first_snapshot', 'last_snapshot'): add[c] = add[c].dt.strftime('%Y-%m-%d')
    add['active_last'] = add.active_last.fillna(False).astype(bool); add['name'] = None; add['type'] = None
    out = pd.concat([m, add[m.columns]], ignore_index=True).astype({'n_snapshots': 'int64', 'active_last': bool}).sort_values(['cik', 'ticker']).reset_index(drop=True)
    y = pd.to_numeric(out.cik, errors='coerce').map(ff)
    viol = (out.cik_basis == 'vendor') & (y.isna() | (pd.to_datetime(out.first_snapshot) < y))
    if viol.any(): sys.exit(f'cik_ticker_map gate FAILED: {int(viol.sum())} vendor rows whose CIK is not operating by first_snapshot')
    W = os.environ.get('MAP_OUT') or M; out.to_parquet(W + '.tmp', index=False); os.replace(W + '.tmp', W)
    print('cik_ticker_map gate: dropped', int(never.sum()), 'non-operating-CIK pairs and', int(late.sum()), 'pairs ending before operating; first_snapshot moved on', int(bad.sum()), 'pairs; recovered pairs added', len(add), 'rows', len(out))


if __name__ == '__main__':
    main()
