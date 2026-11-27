"""eps_ttm_pit: point-in-time trailing-4-quarter EPS per ticker, stepping at each earnings report (quantum-navigator 11-09: free
forward-EPS / P-E proxy for the regime atlas). From benzinga_earnings_full (Massive/Benzinga): quarterly rows (fiscal_period Q1..Q4)
with actual_eps. One row per (ticker, report date): actual_eps, est_eps (the consensus going INTO that report), ttm_eps = sum of the
last 4 reported quarters' actual_eps (NaN unless 4 distinct consecutive quarters), next_report_date (schedule only, no estimate).
available_at = report date + time (time NULL -> 16:00 ET, a conservative close-of-day stamp). P/E = price at t / ttm_eps of the
latest row with available_at <= t.
Why not forward EPS: benzinga_earnings_full keeps ONE estimate per quarter, overwritten until the report, so the estimate for a future
quarter as it stood at an earlier date does not exist before 2026-11-09. Forward EPS vintages accumulate from 2026-11-09 in
benzinga_earnings_vintages_v1 (06:50/17:50 ET snapshots). est_eps here is safe only at its own report (it is the final pre-report value).
Output refdata/eps_ttm_pit_v1.parquet. Usage: eps_ttm_pit.py"""
import os, numpy as np, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
e = pd.read_parquet(R + 'benzinga_earnings_full.parquet', columns=['ticker', 'date', 'time', 'fiscal_period', 'fiscal_year', 'actual_eps',
                                                                    'estimated_eps', 'eps_method', 'currency'])
e = e[e.fiscal_period.isin(['Q1', 'Q2', 'Q3', 'Q4'])].copy()
e['date'] = pd.to_datetime(e.date); e['fy'] = pd.to_numeric(e.fiscal_year, errors='coerce')
e['qn'] = e.fy * 4 + e.fiscal_period.str[1].astype(int)
e = e.sort_values(['ticker', 'date']).drop_duplicates(['ticker', 'qn'], keep='last')
fut = e[e.actual_eps.isna()].groupby('ticker').date.min().rename('next_sched')
r = e[e.actual_eps.notna()].sort_values(['ticker', 'qn']).copy()
g = r.groupby('ticker')
r['ttm_eps'] = g.actual_eps.transform(lambda s: s.rolling(4).sum())
r['consec'] = g.qn.transform(lambda s: s.diff(3)) == 3
r.loc[~r.consec, 'ttm_eps'] = np.nan
r['next_report_date'] = g.date.shift(-1)
r = r.join(fut, on='ticker'); r['next_report_date'] = r.next_report_date.fillna(r.next_sched)
t = r.time.fillna('16:00:00').astype(str).str[:8]
r['available_at'] = pd.to_datetime(r.date.dt.strftime('%Y-%m-%d') + ' ' + t, errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward')
o = r.rename(columns={'date': 'report_date', 'estimated_eps': 'est_eps'})[['ticker', 'report_date', 'available_at', 'fiscal_year', 'fiscal_period',
    'actual_eps', 'est_eps', 'ttm_eps', 'eps_method', 'currency', 'next_report_date']].reset_index(drop=True)
import sys; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from _landing import stamp   # quantum-data 11-27: rows land at the 07:20/18:20 build, up to ~11h after acceptance
o['available_at'] = stamp(o, R + 'eps_ttm_pit_v1.parquet', '2026-11-27').dt.tz_convert('America/New_York')   # max(report time, write time of the build that first carried the row) from 11-27; earlier rows keep the report-time rule
o.to_parquet(R + 'eps_ttm_pit_v1.parquet.part', index=False); os.replace(R + 'eps_ttm_pit_v1.parquet.part', R + 'eps_ttm_pit_v1.parquet')
y = o.report_date.dt.year; print('rows', len(o), 'tickers', o.ticker.nunique(), 'ttm nonnull/yr', o.ttm_eps.notna().groupby(y).sum().to_dict())
