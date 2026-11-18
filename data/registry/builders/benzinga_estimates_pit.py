#!/usr/bin/env python3
"""benzinga_estimates_pit_v1: Benzinga earnings consensus (estimated_eps / estimated_revenue) as it stood AT REPORT TIME.
Test (massive 11-18, quantum-navigator B4) on 309 events reported 11-14..11-18 with our captures:
  last pre-report capture == value read after the report: 294/297; value stable across post-report reads: 307/309.
  So for a REPORTED event the stored estimate is the report-time consensus, provided nobody edited the row later.
Row kept only if the vendor's last_updated <= event + 2 days (no later edit; 65.5% of reported rows since 2012).
Rows edited later (29.8% >30 d, batch edits 2021-10, 2023-01, 2024-12...) are DROPPED: the edit content is unknown.
Actuals and surprises are carried too (109 a_rev_surp, 11-18): with minute cadence the whole row is visible AT the print.
available_at = event time (date+time ET) - 1 minute: the consensus a book knows just before the print. NOT usable
before that: a book reading it days ahead would see the final pre-report consensus (look-ahead of later drift).
Future / unreported events are not in this file (use benzinga_earnings_full captures, resolve_dataset_asof, from 11-14).
Splits: values are as stored by Benzinga (scout: some history split-adjusted after the fact; those rows carry a late
last_updated and are dropped by the rule above)."""
import os, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'benzinga_estimates_pit_v1.parquet'
d = pd.read_parquet(R + 'benzinga_earnings_full.parquet', columns=['benzinga_id', 'ticker', 'date', 'time', 'fiscal_period', 'fiscal_year',
                                                                 'estimated_eps', 'estimated_revenue', 'actual_eps', 'actual_revenue', 'eps_surprise', 'eps_surprise_percent',
                                                                 'revenue_surprise', 'revenue_surprise_percent', 'eps_method', 'revenue_method', 'last_updated', 'importance'])
d = d[d.actual_eps.notna() | d.actual_revenue.notna()].copy()
t = d.time.where(d.time.notna() & (d.time.astype(str).str.len() >= 5), '00:00:00').astype(str)
ev = pd.to_datetime(d.date + ' ' + t, errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward').dt.tz_convert('UTC')
lu = pd.to_datetime(d.last_updated, errors='coerce', utc=True)
keep = ev.notna() & lu.notna() & (lu <= ev + pd.Timedelta(days=2)) & (d.estimated_eps.notna() | d.estimated_revenue.notna())
o = d[keep].assign(event_ts=ev[keep], available_at=ev[keep] - pd.Timedelta(minutes=1))
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('reported rows', len(d), '| kept', len(o), f'({len(o)/len(d):.1%})', '| range', o.date.min(), o.date.max())
