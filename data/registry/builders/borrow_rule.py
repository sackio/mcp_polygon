#!/usr/bin/env python3
"""borrow_rule: daily short-borrow block list, taken over from tradedesk desk 20 td-short-borrow-rule (borrow_rule._gen @4b600a1edc,
11-15; Ben #tradedesk 17:38 data is centralized with massive). Same logic and JSON shape, so readers only change the directory.
Reads  borrow_est_v0/daily/<newest score_day < today>.parquet (quantum-data; published 09:50 ET on score_day; this runs 07:30 ET)
       refdata/levinv_etfs_latest.json (central levered/inverse list)
Writes refdata/borrow_rule/<today>.json (write-once per day) and latest.json (LIVE ONLY):
       {generated, borrow_date, src, rule, universe, htb5, levinv}; htb5 = (fee_ibkr_pct else fee_est_pct) >= 5 or both NaN;
       universe/htb5 carry both the ticker and the IBKR symbol forms.
Read rule (desk 20 _load): newest <D>.json with D <= today, at most 4 calendar days old, else fail closed (no new shorts).
For a replay at D: the file named D is the rule as generated 07:30 ET on D. Usage: borrow_rule.py"""
import datetime as dt, json, os
from pathlib import Path
from zoneinfo import ZoneInfo
import pandas as pd
B = Path('/mnt/server4_store/zquantum/qf-data/refdata/borrow_est_v0/daily')
R = Path('/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); OUT = R / 'borrow_rule'
now = dt.datetime.now(ZoneInfo('America/New_York')); today = now.date()
if today.weekday() >= 5: print('weekend: nothing to do'); raise SystemExit(0)
dates = sorted(p.stem for p in B.iterdir() if p.suffix == '.parquet' and p.stem < str(today))
bd = dates[-1]
b = pd.read_parquet(B / f'{bd}.parquet', columns=['ticker', 'ibkr_symbol', 'fee_ibkr_pct', 'fee_est_pct'])
fee = b.fee_ibkr_pct.fillna(b.fee_est_pct)
h = b[(fee >= 5) | fee.isna()]
names = lambda f: sorted(set(f.ticker.dropna()) | set(f.ibkr_symbol.dropna()))
lev = sorted(json.load(open(R / 'levinv_etfs_latest.json'))['tickers'])
d = dict(generated=now.isoformat(timespec='seconds'), borrow_date=bd,
         src=dict(borrow=f'borrow_est_v0/daily/{bd}.parquet', levinv='refdata/levinv_etfs_latest.json'),
         rule='levinv | fee_ibkr_pct else fee_est_pct >= 5 or both NaN | absent', universe=names(b), htb5=names(h), levinv=lev)
OUT.mkdir(exist_ok=True)
day = OUT / f'{today}.json'
targets = [OUT / 'latest.json'] + ([] if day.exists() else [day])   # the dated file is written once (PIT)
for f in targets:
    tmp = f.with_suffix('.tmp'); tmp.write_text(json.dumps(d)); tmp.replace(f)
print(f'borrow_rule: borrow {bd} rows {len(b)} universe {len(d["universe"])} htb5 {len(d["htb5"])} '
      f'(NaN fee {int(fee.isna().sum())}) levinv {len(lev)} -> {[t.name for t in targets]}', flush=True)
