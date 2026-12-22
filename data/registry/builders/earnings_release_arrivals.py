#!/usr/bin/env python3
"""earnings_release_arrivals_v1: earnings_release_first_time_v1 as one version per source arrival, for the store (stage-ertf;
quantum-reviewer refusal 47a62a99 rule 3: a row visible at earliest_at must not carry fields from sources public later). plan:P20

Per (ticker, report_date): one version at each distinct arrival time among acc_202_at (EDGAR 2.02 acceptance), bz_first_at (Benzinga),
wire_first_at (wire published_at) and wire_first_seen_at (our receipt of the wire item). A version carries only the fields of the
sources that had arrived by its available_at; the others are null. earliest_at / earliest_src are the first arrival's (fixed from the
first version on); bz_lag_vs_earliest_s appears with the Benzinga arrival. bz_sched_time_et (the confirmed schedule time, known
before the release) is on every version. Key [ticker, report_date, available_at], latest_per [ticker, report_date].
Usage: earnings_release_arrivals.py [--src PATH] [--out PATH]"""
import argparse, os
import numpy as np, pandas as pd

RD = '/mnt/server6_nvme_c/massive-refdata' if __import__('os').path.isdir('/mnt/server6_nvme_c/massive-refdata') else '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'   # live refdata = fast6c; NAS = hourly backup (quantum-data e0b22050)
SRC = {'acc_202_at': ['acc_202_at', 'acc_202_accession'], 'bz_first_at': ['bz_first_at', 'bz_title'],
       'wire_first_at': ['wire_first_at', 'wire_source', 'wire_title'], 'wire_first_seen_at': ['wire_first_seen_at']}
EARLIEST_SRC = {'acc_202_at': 'acc_202', 'bz_first_at': 'bz', 'wire_first_at': 'wire'}


def build(w):
    cols = list(w.columns)
    out = []
    for t in SRC:
        a = w[w[t].notna()][['ticker', 'report_date', t]].rename(columns={t: 'available_at'})
        out.append(a)
    arr = pd.concat(out).drop_duplicates(['ticker', 'report_date', 'available_at'])
    v = arr.merge(w, on=['ticker', 'report_date'], how='left', suffixes=('', '_w'))
    v = v.drop(columns=['available_at_w'])
    for t, fs in SRC.items():
        late = v[t].isna() | (v[t] > v['available_at'])
        for f in fs:
            v.loc[late, f] = None if v[f].dtype == object else pd.NaT if 'datetime' in str(v[f].dtype) else np.nan
    first = v.groupby(['ticker', 'report_date'])['available_at'].transform('min')
    assert (first == v['earliest_at']).all(), 'earliest_at is not the first arrival'
    v.loc[v['bz_first_at'].isna(), 'bz_lag_vs_earliest_s'] = np.nan
    v = v[cols].sort_values(['report_date', 'ticker', 'available_at'], kind='stable').reset_index(drop=True)
    return v


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--src', default=f'{RD}/earnings_release_first_time_v1.parquet')
    ap.add_argument('--out', default=f'{RD}/earnings_release_arrivals_v1.parquet')
    a = ap.parse_args()
    w = pd.read_parquet(a.src)
    v = build(w)
    tmp = a.out + '.tmp'; v.to_parquet(tmp, index=False); os.replace(tmp, a.out)
    print('rows', len(v), 'keys', len(w), 'versions per key', round(len(v) / len(w), 3))
