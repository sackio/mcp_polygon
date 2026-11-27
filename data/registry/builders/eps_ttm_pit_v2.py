#!/usr/bin/env python3
"""eps_ttm_pit_v2: eps_ttm_pit_v1 with next_report_date made point-in-time (weekly PIT audit 11-15; quantum-navigator 11-15 12:01).
v1's next_report_date was the REALIZED next report (shift(-1) over later rows): look-ahead. Here it is always NaT - see below.
All other columns as v1 (same source, same rules). Output refdata/eps_ttm_pit_v2.parquet. Usage: eps_ttm_pit_v2.py"""
import os, numpy as np, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
e = pd.read_parquet(R + 'benzinga_earnings_full.parquet', columns=['ticker', 'date', 'time', 'fiscal_period', 'fiscal_year', 'actual_eps',
                                                                    'estimated_eps', 'eps_method', 'currency'])
e = e[e.fiscal_period.isin(['Q1', 'Q2', 'Q3', 'Q4'])].copy()
e['date'] = pd.to_datetime(e.date); e['fy'] = pd.to_numeric(e.fiscal_year, errors='coerce')
e['qn'] = e.fy * 4 + e.fiscal_period.str[1].astype(int)
e = e.sort_values(['ticker', 'date']).drop_duplicates(['ticker', 'qn'], keep='last')
r = e[e.actual_eps.notna()].sort_values(['ticker', 'qn']).copy()
g = r.groupby('ticker')
r['ttm_eps'] = g.actual_eps.transform(lambda s: s.rolling(4).sum())
r['consec'] = g.qn.transform(lambda s: s.diff(3)) == 3
r.loc[~r.consec, 'ttm_eps'] = np.nan
t = r.time.fillna('16:00:00').astype(str).str[:8]
r['available_at'] = pd.to_datetime(r.date.dt.strftime('%Y-%m-%d') + ' ' + t, errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='shift_forward')
o = r.rename(columns={'date': 'report_date', 'estimated_eps': 'est_eps'})[['ticker', 'report_date', 'available_at', 'fiscal_year', 'fiscal_period',
    'actual_eps', 'est_eps', 'ttm_eps', 'eps_method', 'currency']].reset_index(drop=True)

# next_report_date: NOT knowable at report time with the data we hold. earnings_calendar_pit_v1 is an append-only FIRST-SEEN log (no
# retractions) that starts 2026-10-21 and looks only 21 days ahead, so at a report's available_at every listed later date is <=21 days
# out, i.e. a stale projection of the SAME quarter (measured 11-15: all 692 matches were 1-20 days after the report, median 12),
# never the next quarter's date. Column kept for schema compatibility, always NaT. For days-to-earnings at decision time t, query
# earnings_calendar_pit_v1 at t (available_at <= t), not at the report.
o['next_report_date'] = pd.Series(pd.NaT, index=o.index, dtype='datetime64[ns]')
import sys; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from _landing import stamp   # quantum-data 11-27: rows land at the 07:20/18:20 build, up to ~11h after acceptance
o['available_at'] = stamp(o, R + 'eps_ttm_pit_v2.parquet', '2026-11-27').dt.tz_convert('America/New_York')   # max(report time, write time of the build that first carried the row) from 11-27; earlier rows keep the report-time rule
o.to_parquet(R + 'eps_ttm_pit_v2.parquet.part', index=False); os.replace(R + 'eps_ttm_pit_v2.parquet.part', R + 'eps_ttm_pit_v2.parquet')
print('rows', len(o), 'tickers', o.ticker.nunique())
