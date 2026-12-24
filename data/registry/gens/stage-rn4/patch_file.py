#!/usr/bin/env python3
"""stage-rn4: four reviewed renames applied to the LIVE ticker_renames_pit_v1.parquet, every other row unchanged. HEB>AIM added (composite
FIGIs differ, share-class FIGI and CIK equal); PIP>ALT, GALE>SLS, UMRX>COGT move from the month-end date to the first bar of the new ticker.
NOT a full rebuild: that also flips ~480 cik pairs between SPAC shares and warrants (tie order in cik_pairs). plan:P20"""
import os, sys, hashlib, pandas as pd
G = os.path.dirname(os.path.abspath(__file__)); N = 'ticker_renames_pit_v1.parquet'
a = pd.read_parquet(sys.argv[1] if len(sys.argv) > 1 else '/mnt/server6_nvme_c/massive-refdata/' + N)
R = [('PIP', 'ALT', '2017-05-05', '0001326190'), ('GALE', 'SLS', '2018-01-02', '0001390478'), ('HEB', 'AIM', '2019-09-03', '0000946644'), ('UMRX', 'COGT', '2020-10-06', '0001622229')]
drop = pd.Series(False, index=a.index)
for o, n, d, c in R: drop |= (a.old_ticker == o) & (a.new_ticker == n) & (a.cik == c)
print('replaced', a[drop][['old_ticker', 'new_ticker', 'effective_date', 'source']].astype(str).values.tolist()); assert drop.sum() == 3
n = pd.DataFrame(R, columns=['old_ticker', 'new_ticker', 'effective_date', 'cik']); n['effective_date'] = pd.to_datetime(n.effective_date).dt.date
n['known_at'] = pd.to_datetime(n.effective_date).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype(a.known_at.dtype) if str(a.known_at.dtype).endswith('UTC]') else pd.to_datetime(n.effective_date).dt.tz_localize('America/New_York').astype(a.known_at.dtype)
n['source'] = 'reviewed'; n['composite_figi'] = None; n['known_basis'] = 'effective_00ET'
o = pd.concat([a[~drop], n[list(a.columns)]], ignore_index=True).sort_values(['effective_date', 'old_ticker'], kind='stable').reset_index(drop=True)
assert not o.duplicated(['old_ticker', 'new_ticker', 'effective_date']).any() and len(o) == len(a) + 1 and (o.dtypes == a.dtypes).all()
k = lambda d: set(map(tuple, d.astype(str).values.tolist())); print('removed', len(k(a) - k(o)), 'added', len(k(o) - k(a))); assert len(k(a) - k(o)) == 3 and len(k(o) - k(a)) == 4
os.makedirs(G + '/out', exist_ok=True); o.to_parquet(f'{G}/out/{N}', index=False)
print('rows', len(a), '->', len(o), 'sha', hashlib.sha256(open(f'{G}/out/{N}', 'rb').read()).hexdigest())
