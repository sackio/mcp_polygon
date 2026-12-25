#!/usr/bin/env python3
"""Three refdata files as rows that carry the time each was first known (quantum-navigator 57e18fe3 / 9a3ba46d, quantum-data 2dc51808, plan:P20).
available_at and known_basis: 'capture' = our own daily capture first held the row then (a row already in our FIRST capture proves nothing and is 'assumed');
'assumed' = the rule below, for rows older than our captures.
openfda_first_approvals_pit_v1   key [application_number]: openfda_drug_submissions rows with submission_type ORIG, status AP. assumed = action date + 14 days 00:00 ET: openFDA lists
    an approval days late (98 approvals since 2026-11: first in our daily capture 3.3 to 13.6 days after the action date, median 5.3, none within 3), so the file's own +1 day is too early.
    2 further ones were listed 322 and 3,328 days late (quantum-data): about 2% of the assumed rows may have been listed much later than + 14 days, and nothing says which.
    Every row's payload is that of the first _snapshots/openfda_drug_submissions file holding the (application, submission, AP) row, and a later change stays out. On assumed rows sponsor_name, ticker,
    ticker_confidence, marketing_status and application_docs_date are null: the file overwrites them (NURTEC, 2020: sponsor PFIZER, who bought it in 2022), so nobody read those values then
    (quantum-reviewer 023b02c0). On capture rows ticker / ticker_confidence = sponsor_ticker_map_pit_v1 (source fda, mapped, confidence high or medium) as known at available_at, by that
    capture's sponsor; null when the sponsor has no listed US issuer or several.
    On capture rows sponsor_earlier_approvals = how many original approvals (NDA, BLA and ANDA) with an earlier action date the SAME capture file held for that sponsor, and sponsor_first_approval = none.
    Sponsor names are compared without company words (INC, LTD, PHARMS, LABS, 'A SANOFI CO' ...): GENENTECH = GENENTECH INC. A name that hides its parent still counts as a sponsor of its own. The file names
    today's owner of an old application, so approvals a company sold do not count and ones it bought do. Null on assumed rows: nobody read those sponsor names then.
    assumed_letter = an assumed row (same available_at rule) of an NDA or BLA whose sponsor the FDA's own approval letter names, first visible 2025-12-23..2026-11-15: sponsor_name, ticker,
    ticker_confidence and the earlier approvals come from refdata openfda_letter_sponsors.parquet, a frozen file (quantum-feed crates/qf-data/pipeline/refdata-scripts/fda_letter_sponsors.py).
cleveland_nowcast_pit_v1   key [ref_month, asof_date, series]. assumed = asof_date 23:59 ET; modelled_backcast = the same time on asof_date before 2014-04-01: the Cleveland Fed says its site
    has carried daily estimates since early 2014, so nobody could read those that day.
occ_options_volume_pit_v1  key [date, underlying, available_at], a restated day is a later row. assumed = the next day 07:30 ET, just after
    our own captures land (~07:15 ET); no source shows an earlier time (quantum-data 46f807c5). The 500 most active underlyings a day only: a missing row is not zero volume.
Usage: first_known_pit.py --out-dir DIR [--refdata DIR] [--snap DIR]"""
import argparse, os, re, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument('--out-dir', required=True); ap.add_argument('--refdata', default='/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); ap.add_argument('--snap')
a = ap.parse_args(); R = a.refdata; SN = a.snap or R + '/_snapshots'; NY = 'America/New_York'
U = lambda s: pd.to_datetime(s, utc=True).astype('datetime64[ns, UTC]')
def et(d, h, m, add=0): return U((pd.to_datetime(d).dt.normalize() + pd.Timedelta(days=add, hours=h, minutes=m)).dt.tz_localize(NY, nonexistent='shift_forward', ambiguous=False))
def write(d, name, key):
    assert not d.duplicated(key).any(), (name, 'duplicate key', int(d.duplicated(key).sum())); assert d.available_at.notna().all(), name
    d = d.sort_values(key).reset_index(drop=True); p = f'{a.out_dir}/{name}.parquet'; d.to_parquet(p + '.part', index=False); os.replace(p + '.part', p)
    print(name, 'rows', len(d), d.known_basis.value_counts().to_dict(), 'first', d.available_at.min(), 'last', d.available_at.max(), flush=True); return d

# openFDA
K = ['application_number', 'submission_type', 'submission_number']
WORDS = re.compile(r"\b(INC|INCORPORATED|LTD|LIMITED|LLC|LP|CORP|CORPORATION|CO|COMPANY|PLC|SA|AG|GMBH|NV|BV|AB|AS|SPA|SRL|USA|US|INTL|INTERNATIONAL|HOLDINGS?|GROUP|PHARMS?|PHARMACEUTICALS?|PHARMA|LABS?|LABORATORIES|LABORATORY|PRIVATE|PVT|BIOSCIENCES?|BIOLOGICS|THERAPEUTICS|THERAPS|BIOTECHNOLOGY|BIOTECH|BIOPHARMA|DEVELOPMENT|DEV|AND|THE|OF)\b")
def sponsor(s):
    t = re.sub(r'[^A-Z0-9 ]', ' ', str(s).upper().replace("'", '')); t = re.sub(r'\bAN? [A-Z0-9 ]+ CO(MPANY)?\b.*$', ' ', t); return ' '.join(WORDS.sub(' ', t).split()) or ' '.join(t.split())
def earlier(x):   # per row of one file: the sponsor's original approvals with an earlier action date
    n = x.sponsor_name.map(sponsor); d = pd.to_datetime(x.submission_status_date); r = d.groupby(n).rank(method='min') - 1; return r.where(x.sponsor_name.notna())
def orig(p):
    x = pd.read_parquet(p); x = x[x.submission_type.eq('ORIG') & x.submission_status.eq('AP') & x.submission_status_date.notna()].drop(columns='available_at', errors='ignore').drop_duplicates(K)
    o = x.sort_values(['submission_status_date', 'submission_number']).drop_duplicates('application_number'); x['sponsor_earlier_approvals'] = earlier(o).reindex(x.index); return x   # one per application
c = pd.read_csv(f'{SN}/openfda_drug_submissions/_captures.tsv', sep='\t').sort_values('capture_at'); first = {}; parts = []
now = orig(f'{R}/openfda_drug_submissions.parquet')
for i, (x, at) in enumerate([(orig(f'{SN}/openfda_drug_submissions/{r.file}'), r.capture_at) for r in c.itertuples()] + [(now, None)]):   # None: not in any capture yet
    ks = list(x[K].itertuples(index=False, name=None)); new = np.array([k not in first for k in ks], bool); first.update({k: (i, at) for k, n in zip(ks, new) if n}); parts.append(x[new].reindex(columns=now.columns))
f = pd.concat(parts, ignore_index=True)
z = [(first[k] if first[k][1] is not None else None) for k in f[K].itertuples(index=False, name=None)]
print('openFDA captures', len(c), 'original approvals ever held', len(f), 'in the file now', len(now), flush=True)
cap = U(pd.Series([v[1] if v and v[0] > 0 else (None if v else pd.Timestamp.now('UTC').isoformat()) for v in z], index=f.index, dtype=object))   # not in any capture yet: first held by this build
f['available_at'] = cap.fillna(et(f.submission_status_date, 0, 0, 14)); f['known_basis'] = np.where(cap.notna(), 'capture', 'assumed')
fc = U(c.capture_at).min(); f.loc[f.known_basis.eq('assumed') & (f.available_at > fc), 'available_at'] = fc   # held by the first capture
f = f.sort_values(['application_number', 'submission_status_date', 'submission_number']).drop_duplicates('application_number', keep='first')
m = pd.read_parquet(f'{R}/sponsor_ticker_map_pit_v1.parquet'); m = m[m.source.eq('fda')].copy(); m['available_at'] = U(m.available_at); m = m.sort_values('available_at')
j = f[['application_number', 'sponsor_name', 'available_at']].merge(m[['source_name', 'ticker', 'mapped', 'confidence', 'available_at']], left_on='sponsor_name', right_on='source_name', suffixes=('', '_m'))
j = j[j.available_at_m <= j.available_at].sort_values('available_at_m').drop_duplicates(['application_number', 'ticker'], keep='last'); j = j[j.mapped & j.confidence.isin(['high', 'medium'])]
j = j[~j.duplicated('application_number', keep=False)].set_index('application_number')
f['sponsor_first_approval'] = f.sponsor_earlier_approvals.eq(0).astype('boolean').where(f.sponsor_earlier_approvals.notna()); f['sponsor_earlier_approvals'] = f.sponsor_earlier_approvals.astype('Int32')
f['ticker'] = f.application_number.map(j.ticker); f['ticker_confidence'] = f.application_number.map(j.confidence)
f.loc[f.known_basis.eq('assumed'), ['sponsor_name', 'ticker', 'ticker_confidence', 'marketing_status', 'application_docs_date', 'sponsor_earlier_approvals', 'sponsor_first_approval']] = None
L = pd.read_parquet(f'{R}/openfda_letter_sponsors.parquet').set_index('application_number'); q = f.known_basis.eq('assumed') & f.application_number.isin(L.index); k = f.application_number[q]
assert (f.available_at[q] == k.map(L.available_at)).all() and (L.file_captured_at < L.available_at).all(), 'a letter row was counted for another time than the one it is served at'
f.loc[q, 'sponsor_name'] = k.map(L.letter_sponsor); f.loc[q, 'ticker'] = k.map(L.ticker); f.loc[q, 'ticker_confidence'] = k.map(L.ticker_confidence); f.loc[q, 'sponsor_earlier_approvals'] = k.map(L.earlier).astype('Int32')
f.loc[q, 'sponsor_first_approval'] = k.map(L.earlier).eq(0).astype('boolean'); f.loc[q, 'known_basis'] = 'assumed_letter'
f = write(f, 'openfda_first_approvals_pit_v1', ['application_number'])
g = f[f.known_basis.eq('capture')]; lag = (g.available_at - et(g.submission_status_date, 0, 0)).dt.total_seconds() / 86400
print('  days from action date to our first capture:', lag.describe(percentiles=[.1, .5, .9]).round(1).to_dict(), '| approvals since 2016 with a ticker', int(f[f.submission_status_date >= '2016'].ticker.notna().sum()), 'of', int((f.submission_status_date >= '2016').sum()),
      '| NDA/BLA only', int(f[(f.submission_status_date >= '2016') & ~f.application_number.str.startswith('ANDA')].ticker.notna().sum()), 'of', int(((f.submission_status_date >= '2016') & ~f.application_number.str.startswith('ANDA')).sum()))
for name, src, dcol, (dd, hh, mi), key in (('cleveland_nowcast_pit_v1', 'cleveland_nowcast', 'asof_date', (0, 23, 59), ['ref_month', 'asof_date', 'series']), ('occ_options_volume_pit_v1', 'occ_options_volume', 'date', (1, 7, 30), ['date', 'underlying', 'available_at'])):
    d = pd.read_parquet(f'{R}/{src}.parquet').drop(columns='available_at'); d['captured_at'] = U(d.captured_at); rule = et(d[dcol], hh, mi, dd)
    base = d.captured_at.min().floor('D') + pd.Timedelta(days=1)   # the day the first capture ran: its rows are the backfill
    live = (d.captured_at >= base) | d.duplicated([k for k in key if k != 'available_at'], keep=False) & (d.captured_at > d.captured_at.min() + pd.Timedelta(days=1))
    d['available_at'] = d.captured_at.where(live, rule); d['known_basis'] = np.where(live, 'capture', 'assumed')
    if name == 'cleveland_nowcast_pit_v1': d.loc[(d.known_basis == 'assumed') & (pd.to_datetime(d.asof_date) < '2014-04-01'), 'known_basis'] = 'modelled_backcast'
    d = write(d, name, key)
    print('  first capture day', base - pd.Timedelta(days=1), 'live rows: hours from the rule time to capture p50/p90', ((d.available_at - et(d[dcol], 23, 59))[d.known_basis.eq('capture')].dt.total_seconds() / 3600).quantile([.5, .9]).round(1).tolist())
