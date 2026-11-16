#!/usr/bin/env python3
"""htb5_ok: shortable ok-list, taken over from tradedesk desk 109 CronJob fundamentals-htb5-oklist (htb_flag.py --ok-list, 11-15;
Ben #tradedesk 17:38). Same rule and text format: names in the NEWEST borrow_est_v0/daily/<day>.parquet (incl. today's, published
09:50 ET; this runs 10:00 ET) with fee = fee_ibkr_pct else fee_est_pct, fee notna and < 5 (%), type_code not 2/3. Refuses to write
if fewer than 1000 names pass.
Writes refdata/borrow_rule/htb5_ok/<RUN DATE>.txt (write-once; "# asof <borrow day>" header then one ticker per line) and htb5_ok/latest.txt
(LIVE ONLY). 11-16: named by the ET run date, not the borrow day (borrow can publish after 10:00, so a borrow-day name was look-ahead).
Replay rule: for a decision at t on D use <D>.txt if t >= 10:00 ET on D, else the newest file dated < D."""
import datetime as dt, os
from zoneinfo import ZoneInfo
import pandas as pd
root = '/mnt/server4_store/zquantum/qf-data/refdata/borrow_est_v0/daily'
OD = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/borrow_rule/htb5_ok/'
if dt.datetime.now(ZoneInfo('America/New_York')).weekday() >= 5: print('weekend: nothing to do'); raise SystemExit(0)
day = sorted(f[:10] for f in os.listdir(root) if f[:2] == '20' and f.endswith('.parquet'))[-1]
b = pd.read_parquet(f'{root}/{day}.parquet').drop_duplicates('ticker', keep='last').set_index('ticker')
fee = b['fee_ibkr_pct'].fillna(b['fee_est_pct'])
ok = sorted(b.index[fee.notna() & (fee < 5) & ~b['type_code'].isin([2.0, 3.0])])
if len(ok) < 1000: raise SystemExit(f'ok-list {day}: only {len(ok)} names pass, refusing to write (borrow file looks broken)')
os.makedirs(OD, exist_ok=True)
txt = f'# asof {day}\n' + '\n'.join(ok) + '\n'
run = dt.datetime.now(ZoneInfo('America/New_York')).strftime('%Y-%m-%d')
targets = [OD + 'latest.txt'] + ([] if os.path.exists(OD + f'{run}.txt') else [OD + f'{run}.txt'])
for f in targets:
    open(f + '.tmp', 'w').write(txt); os.replace(f + '.tmp', f)
print(f'htb5_ok asof {day}: {len(ok):,} of {len(b):,} pass -> {[os.path.basename(t) for t in targets]}')
