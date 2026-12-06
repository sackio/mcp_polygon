#!/usr/bin/env python3
"""benzinga_estimates_pit_v1 (STAGED 12-06 massive/p87; replaces data/registry/builders/benzinga_estimates_pit.py at the gen).
Benzinga earnings consensus (estimated_eps / estimated_revenue) as a book could know it before the report.
CHANGES vs live builder (quantum-reviewer d8060453 #6):
 1. actual_* and *_surprise* are DROPPED. Measured 12-06 on 710 events bracketed by our 3h captures (11-15..12-06): actual_eps was
    still NULL in a capture taken after date+time on 555 of them (lower-bound lag p50 0.9h, p90 11h, p99 161h). With
    available_at = event-1min the old file showed actuals ~1min BEFORE the print. Actuals come from benzinga_earnings_full
    under its field_avail rule (last_updated + 52,500 s).
 2. CAPTURE ERA (events at/after the first capture, 2026-11-15 02:27Z): the event universe is every benzinga_id seen in the
    earnings_full captures, reported or not (not row presence of an actual). Value = the LAST capture strictly before the
    event time; available_at = that capture's capture_at (observed, not modelled).
 3. HISTORY (before the first capture): unchanged rule -- reported rows whose last_updated <= event + 2 days, available_at =
    event - 1 minute (the stored estimate equals report-time consensus 294/297, massive 11-18). MODELLED.
Column basis: avail_basis = 'capture' | 'modelled_lu2d'."""
import os, pandas as pd, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S = R + '_snapshots/benzinga_earnings_full/'
OUT = os.environ.get('OUT', R + 'benzinga_estimates_pit_v1.parquet')
COLS = ['benzinga_id', 'ticker', 'date', 'time', 'fiscal_period', 'fiscal_year', 'estimated_eps', 'estimated_revenue',
        'eps_method', 'revenue_method', 'last_updated', 'importance']
ET = 'America/New_York'

def ev_utc(d):
    t = d.time.where(d.time.notna() & (d.time.astype(str).str.len() >= 5), '00:00:00').astype(str)
    return pd.to_datetime(d.date + ' ' + t, errors='coerce').dt.tz_localize(ET, ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')

cap = pd.read_csv(S + '_captures.tsv', sep='\t'); cap['capture_at'] = pd.to_datetime(cap.capture_at, utc=True)
c0 = cap.capture_at.min(); d0 = (c0.tz_convert(ET) - pd.Timedelta(days=1)).strftime('%Y-%m-%d')
fr = []
for _, r in cap.iterrows():
    t = pq.read_table(S + r.file, columns=COLS, filters=[('date', '>=', d0)]).to_pandas(); t['cap'] = r.capture_at; fr.append(t)
a = pd.concat(fr, ignore_index=True); a['event_ts'] = ev_utc(a)
a = a[a.event_ts.notna() & (a.event_ts >= c0) & (a.cap < a.event_ts) & (a.estimated_eps.notna() | a.estimated_revenue.notna())]
cap_rows = a.sort_values('cap').drop_duplicates('benzinga_id', keep='last').rename(columns={'cap': 'available_at'})
cap_rows['avail_basis'] = 'capture'

h = pd.read_parquet(R + 'benzinga_earnings_full.parquet', columns=COLS + ['actual_eps', 'actual_revenue'])
h = h[h.actual_eps.notna() | h.actual_revenue.notna()].copy(); h['event_ts'] = ev_utc(h)
lu = pd.to_datetime(h.last_updated, errors='coerce', utc=True)
keep = h.event_ts.notna() & lu.notna() & (lu <= h.event_ts + pd.Timedelta(days=2)) & (h.estimated_eps.notna() | h.estimated_revenue.notna()) & (h.event_ts < c0)
hist = h[keep].drop(columns=['actual_eps', 'actual_revenue']).assign(available_at=lambda x: x.event_ts - pd.Timedelta(minutes=1), avail_basis='modelled_lu2d')

o = pd.concat([hist, cap_rows[hist.columns]], ignore_index=True).sort_values(['event_ts', 'ticker']).reset_index(drop=True)
assert not (o.available_at >= o.event_ts).any(), 'an estimate stamped at/after its own event'
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('rows', len(o), '| history', len(hist), '| capture-era', len(cap_rows), '| range', o.date.min(), o.date.max(), '| first capture', c0)
