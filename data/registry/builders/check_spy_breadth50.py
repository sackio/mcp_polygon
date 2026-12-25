#!/usr/bin/env python3
"""Gate for spy_breadth50_daily.parquet after build_spy_breadth50.py (tradedesk-11 book_breadth10 reads it by 09:00 ET).
FAIL (exit 1) when: day_aggs refresh status not ok, max(date) < the previous XNYS session, or n_with_sma < 400 on the newest row.
Runs under run_quiet (k8s CronJob spy-breadth50), which wakes massive only on failure; massive routes to thread-tradedesk-11."""
import json, sys, datetime as dt
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon'
st = json.load(open(f'{R}/.cache/refdata_refresh_status.json')).get('day_aggs') or {}
t = pd.read_parquet(f'{R}/data/refdata/spy_breadth50_daily.parquet')
last = t.sort_values('date').iloc[-1]
import exchange_calendars as xc
cal = xc.get_calendar('XNYS'); today = pd.Timestamp(dt.datetime.now(dt.timezone(dt.timedelta(hours=-5))).date())
prev = cal.date_to_session(today - pd.Timedelta(days=1), direction='previous')  # works on holidays and weekends too
bad = []
if not st.get('ok'): bad.append(f"day_aggs status not ok: {st.get('msg')}")
if pd.Timestamp(last.date) < prev: bad.append(f'max(date) {last.date} < previous session {prev.date()}')
if last.n_with_sma < 400: bad.append(f'n_with_sma {last.n_with_sma} < 400')
print('SPY_BREADTH50', 'FAIL ' + '; '.join(bad) if bad else f'OK {last.date} n_with_sma={last.n_with_sma} pct={last.pct_above_50d:.1f}')
sys.exit(1 if bad else 0)
