#!/usr/bin/env python3
"""earnings_release_arrivals_v1: earnings_release_first_time_v1 as one version per source arrival, for the store (stage-ertf;
quantum-reviewer refusal 47a62a99 rule 3: a row visible at earliest_at must not carry fields from sources public later). plan:P20

Per (ticker, report_date): one version at each distinct arrival time among the EDGAR release of the 8-K 2.02 (_apis_util.edgar_release of
acc_202_at: acceptance + 5 min; 06:10 ET on the filing date if EDGAR held it overnight), bz_first_at (Benzinga), wire_first_at (wire
published_at) and wire_first_seen_at (our receipt of the wire item). Until 12-23 the 8-K arrived at acceptance, before anyone could read it
(navigator 31a901a2, a3d5a408). A version carries only the fields of the
sources that had arrived by its available_at; the others are null. earliest_at / earliest_src are the first arrival's, the 8-K counted at its EDGAR release (fixed from the
first version on); bz_lag_vs_earliest_s appears with the Benzinga arrival. bz_sched_time_et is Benzinga's CURRENT
schedule time, which it fills in or changes after the print, so it is null from report_date SCHED_NULL_FROM on; the rows of PUBLISHED_SCHED keep the
value they were published with (the store refuses a changed published row: JOB, 12-30). As known at the time: benzinga_earnings_vintages_v1. Key [ticker, report_date, available_at], latest_per [ticker, report_date].
Usage: earnings_release_arrivals.py [--src PATH] [--filings PATH] [--out PATH]"""
import argparse, os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from _apis_util import edgar_release

RD = '/mnt/server6_nvme_c/massive-refdata' if __import__('os').path.isdir('/mnt/server6_nvme_c/massive-refdata') else '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'   # live refdata = fast6c; NAS = hourly backup (quantum-data e0b22050)
SRC = {'acc_202_at': ['acc_202_at', 'acc_202_accession'], 'bz_first_at': ['bz_first_at', 'bz_title'],
       'wire_first_at': ['wire_first_at', 'wire_source', 'wire_title'], 'wire_first_seen_at': ['wire_first_seen_at']}
SCHED_NULL_FROM = '2026-12-28'; PUBLISHED_SCHED = {('AVXL', '2026-12-29'): '16:00:00', ('YRD', '2026-12-30'): '05:30:00'}   # frozen: never add to it
EARLIEST_SRC = {'acc_202_at': 'acc_202', 'bz_first_at': 'bz', 'wire_first_at': 'wire'}


def build(w, filed):
    """w = earnings_release_first_time_v1; filed = accession -> SEC filingDate."""
    cols = list(w.columns); w = w.copy()
    fd = w['acc_202_accession'].map(filed)
    if (n := int((w['acc_202_at'].notna() & fd.isna()).sum())): raise SystemExit(f'REFUSED: {n} 8-Ks have no filing date; nothing written')
    arr_t = {t: w[t] for t in SRC}; arr_t['acc_202_at'] = edgar_release(w['acc_202_at'], fd)
    for t in SRC: w['_t_' + t] = arr_t[t]
    e = w[['_t_' + t for t in EARLIEST_SRC]]
    w['earliest_at'] = e.min(axis=1); w['earliest_src'] = e.eq(w['earliest_at'], axis=0).idxmax(axis=1).str[3:].map(EARLIEST_SRC)
    w['bz_lag_vs_earliest_s'] = (w['bz_first_at'] - w['earliest_at']).dt.total_seconds()
    out = []
    for t in SRC:
        a = w[w['_t_' + t].notna()][['ticker', 'report_date', '_t_' + t]].rename(columns={'_t_' + t: 'available_at'})
        out.append(a)
    arr = pd.concat(out).drop_duplicates(['ticker', 'report_date', 'available_at'])
    v = arr.merge(w, on=['ticker', 'report_date'], how='left', suffixes=('', '_w'))
    v = v.drop(columns=['available_at_w'])
    for t, fs in SRC.items():
        late = v[t].isna() | (v['_t_' + t] > v['available_at'])
        for f in fs:
            v.loc[late, f] = None if v[f].dtype == object else pd.NaT if 'datetime' in str(v[f].dtype) else np.nan
    first = v.groupby(['ticker', 'report_date'])['available_at'].transform('min')
    assert (first == v['earliest_at']).all(), 'earliest_at is not the first arrival'
    assert not (v['available_at'] <= v['acc_202_at']).any(), 'an 8-K is visible at or before its SEC acceptance'
    v.loc[v['bz_first_at'].isna(), 'bz_lag_vs_earliest_s'] = np.nan
    new = v['report_date'] >= SCHED_NULL_FROM
    v.loc[new, 'bz_sched_time_et'] = pd.Series([PUBLISHED_SCHED.get(k) for k in zip(v.loc[new, 'ticker'], v.loc[new, 'report_date'])], index=v.index[new], dtype=object)
    v = v[cols].sort_values(['report_date', 'ticker', 'available_at'], kind='stable').reset_index(drop=True)
    return v


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--src', default=f'{RD}/earnings_release_first_time_v1.parquet')
    ap.add_argument('--out', default=f'{RD}/earnings_release_arrivals_v1.parquet')
    ap.add_argument('--filings', default=f'{RD}/sec_filing_events_v2.parquet')
    a = ap.parse_args()
    w = pd.read_parquet(a.src)
    s = pd.read_parquet(a.filings, columns=['accession', 'filedDate']).drop_duplicates('accession')
    v = build(w, s.set_index('accession')['filedDate'])
    tmp = a.out + '.tmp'; v.to_parquet(tmp, index=False); os.replace(tmp, a.out)
    print('rows', len(v), 'keys', len(w), 'versions per key', round(len(v) / len(w), 3))
