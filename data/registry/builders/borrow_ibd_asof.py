#!/usr/bin/env python3
"""borrow_ibd_asof: as-of daily borrow files from MEASURED IBKR fees (iborrowdesk_daily_v1), in the borrow_est_v0 daily shape, for replays
before borrow_est_v0_daily starts (2026-11-10). Requested by thread-tradedesk-22 (macro books) 11-16, tradedesk coach approved 06:44.
File daily/<D>.parquet holds, per ticker, the newest iBorrowDesk row dated STRICTLY BEFORE D (a row aggregates its whole day, so it is known
after that day's close), if that row is at most 5 calendar days old. fee_ibkr_pct = that fee; fee_est_pct = NaN (no model). Columns:
ticker, ibkr_symbol (= ticker), fee_ibkr_pct, fee_est_pct, ibd_date, score_day. D = every session date in iborrowdesk_daily_v1 after the
first, up to END (default 2026-11-09). A ticker absent from a file was not pulled or had no fresh row: treat as NOT shortable.
Write-once per file. Usage: borrow_ibd_asof.py [END]"""
import os, sys, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'; OD = R + 'borrow_ibd_asof_v1/daily/'
END = sys.argv[1] if len(sys.argv) > 1 else '2026-11-09'
d = pd.read_parquet(R + 'iborrowdesk_daily_v1.parquet', columns=['ticker', 'date', 'fee']).dropna(subset=['fee'])
d = d.sort_values(['date', 'ticker'])
days = sorted(d.date.unique()); os.makedirs(OD, exist_ok=True); n = 0
for D in days[1:]:
    D = pd.Timestamp(D)
    if D > pd.Timestamp(END): break
    f = OD + f'{D.date()}.parquet'
    if os.path.exists(f): continue
    w = d[(d.date < D) & (d.date >= D - pd.Timedelta(days=5))].drop_duplicates('ticker', keep='last')
    o = pd.DataFrame({'ticker': w.ticker.values, 'ibkr_symbol': w.ticker.values, 'fee_ibkr_pct': w.fee.values.astype(float),
                      'fee_est_pct': float('nan'), 'ibd_date': w.date.dt.strftime('%Y-%m-%d').values, 'score_day': str(D.date())})
    o.to_parquet(f + '.part', index=False); os.replace(f + '.part', f); n += 1
print('borrow_ibd_asof: wrote', n, 'files to', OD, flush=True)
