#!/usr/bin/env python3
"""Three refdata files as rows that carry the time each was first known (quantum-navigator 57e18fe3 / 9a3ba46d, quantum-data 2dc51808, plan:P20).
available_at and known_basis: 'capture' = our own daily capture first held the row then (a row already in our FIRST capture proves nothing and is 'assumed');
'assumed' = the rule below, for rows older than our captures.
openfda_first_approvals_pit_v1   key [application_number]: openfda_drug_submissions rows with submission_type ORIG, status AP. assumed = action date + 14 days 00:00 ET: openFDA lists
    an approval days late (98 approvals since 2026-11: first in our daily capture 3.3 to 13.6 days after the action date, median 5.3, none within 3), so the file's own +1 day is too early.
    2 further ones were listed 322 and 3,328 days late (quantum-data): about 2% of the assumed rows may have been listed much later than + 14 days, and nothing says which.
    The capture is the first _snapshots/openfda_drug_submissions file holding the (application, submission, AP) row. ticker / ticker_confidence = sponsor_ticker_map_pit_v1
    (source fda, mapped, confidence high or medium) as known at available_at; null when the sponsor has no listed US issuer or several.
cleveland_nowcast_pit_v1   key [ref_month, asof_date, series]. assumed = asof_date 23:59 ET.
occ_options_volume_pit_v1  key [date, underlying, available_at], a restated day is a later row. assumed = the next day 07:30 ET, just after
    our own captures land (~07:15 ET); no source shows an earlier time (quantum-data 46f807c5). The 500 most active underlyings a day only: a missing row is not zero volume.
Usage: first_known_pit.py --out-dir DIR [--refdata DIR] [--snap DIR]"""
import argparse, os, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument('--out-dir', required=True); ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); ap.add_argument('--snap')
a = ap.parse_args(); R = a.refdata; SN = a.snap or R + '/_snapshots'; NY = 'America/New_York'
U = lambda s: pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]')
def et(d, h, m, add=0): return U((pd.to_datetime(d).dt.normalize() + pd.Timedelta(days=add, hours=h, minutes=m)).dt.tz_localize(NY, nonexistent='shift_forward', ambiguous=False))
def write(d, name, key):
    assert not d.duplicated(key).any(), (name, 'duplicate key', int(d.duplicated(key).sum())); assert d.available_at.notna().all(), name
    d['inputs_visible_at'] = d.available_at.astype('datetime64[ns, UTC]').astype('int64')   # the store build asks it of a derived_asof table
    d = d.sort_values(key).reset_index(drop=True); p = f'{a.out_dir}/{name}.parquet'; d.to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
    print(name, 'rows', len(d), d.known_basis.value_counts().to_dict(), 'first', d.available_at.min(), 'last', d.available_at.max(), flush=True); return d

# openFDA
f = pd.read_parquet(f'{R}/openfda_drug_submissions.parquet'); K = ['application_number', 'submission_type', 'submission_number']
f = f[f.submission_type.eq('ORIG') & f.submission_status.eq('AP') & f.submission_status_date.notna()].drop(columns='available_at')
c = pd.read_csv(f'{SN}/openfda_drug_submissions/_captures.tsv', sep='\t'); first = {}
for i, r in enumerate(c.sort_values('capture_at').itertuples()):
    x = pd.read_parquet(f'{SN}/openfda_drug_submissions/{r.file}', columns=K + ['submission_status']); x = x[x.submission_type.eq('ORIG') & x.submission_status.eq('AP')]
    for k in x[K].itertuples(index=False, name=None): first.setdefault(k, (i, r.capture_at))
z = [first.get(k) for k in f[K].itertuples(index=False, name=None)]
cap = U(pd.Series([v[1] if v and v[0] > 0 else (None if v else pd.Timestamp.now('UTC').isoformat()) for v in z], index=f.index, dtype=object))   # not in any capture yet: first held by this build
f['available_at'] = cap.fillna(et(f.submission_status_date, 0, 0, 14)); f['known_basis'] = np.where(cap.notna(), 'capture', 'assumed')
fc = U(c.capture_at).min(); f.loc[f.known_basis.eq('assumed') & (f.available_at > fc), 'available_at'] = fc   # held by the first capture
f = f.sort_values(['application_number', 'submission_status_date', 'submission_number']).drop_duplicates('application_number', keep='first')
m = pd.read_parquet(f'{R}/sponsor_ticker_map_pit_v1.parquet'); m = m[m.source.eq('fda')].copy(); m['available_at'] = U(m.available_at); m = m.sort_values('available_at')
j = f[['application_number', 'sponsor_name', 'available_at']].merge(m[['source_name', 'ticker', 'mapped', 'confidence', 'available_at']], left_on='sponsor_name', right_on='source_name', suffixes=('', '_m'))
j = j[j.available_at_m <= j.available_at].sort_values('available_at_m').drop_duplicates(['application_number', 'ticker'], keep='last'); j = j[j.mapped & j.confidence.isin(['high', 'medium'])]
j = j[~j.duplicated('application_number', keep=False)].set_index('application_number')
f['ticker'] = f.application_number.map(j.ticker); f['ticker_confidence'] = f.application_number.map(j.confidence)
f = write(f, 'openfda_first_approvals_pit_v1', ['application_number'])
g = f[f.known_basis.eq('capture')]; lag = (g.available_at - et(g.submission_status_date, 0, 0)).dt.total_seconds() / 86400
print('  days from action date to our first capture:', lag.describe(percentiles=[.1, .5, .9]).round(1).to_dict(), '| approvals since 2016 with a ticker', int(f[f.submission_status_date >= '2016'].ticker.notna().sum()), 'of', int((f.submission_status_date >= '2016').sum()),
      '| NDA/BLA only', int(f[(f.submission_status_date >= '2016') & ~f.application_number.str.startswith('ANDA')].ticker.notna().sum()), 'of', int(((f.submission_status_date >= '2016') & ~f.application_number.str.startswith('ANDA')).sum()))
for name, src, dcol, (dd, hh, mi), key in (('cleveland_nowcast_pit_v1', 'cleveland_nowcast', 'asof_date', (0, 23, 59), ['ref_month', 'asof_date', 'series']), ('occ_options_volume_pit_v1', 'occ_options_volume', 'date', (1, 7, 30), ['date', 'underlying', 'available_at'])):
    d = pd.read_parquet(f'{R}/{src}.parquet').drop(columns='available_at'); d['captured_at'] = U(d.captured_at); rule = et(d[dcol], hh, mi, dd)
    base = d.captured_at.min().floor('D') + pd.Timedelta(days=1)   # the day the first capture ran: its rows are the backfill
    live = (d.captured_at >= base) | d.duplicated([k for k in key if k != 'available_at'], keep=False) & (d.captured_at > d.captured_at.min() + pd.Timedelta(days=1))
    d['available_at'] = d.captured_at.where(live, rule); d['known_basis'] = np.where(live, 'capture', 'assumed'); d = write(d, name, key)
    print('  first capture day', base - pd.Timedelta(days=1), 'live rows: hours from the rule time to capture p50/p90', ((d.available_at - et(d[dcol], 23, 59))[d.known_basis.eq('capture')].dt.total_seconds() / 3600).quantile([.5, .9]).round(1).tolist())
