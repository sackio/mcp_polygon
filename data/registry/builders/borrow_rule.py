#!/usr/bin/env python3
"""borrow_rule: daily short-borrow block list, taken over from tradedesk desk 20 td-short-borrow-rule (borrow_rule._gen @4b600a1edc,
11-15; Ben #tradedesk 17:38 data is centralized with massive). Same logic and JSON shape, so readers only change the directory.
Reads  borrow_est_v0/daily/<newest score_day < today>.parquet (quantum-data; published 09:50 ET on score_day; this runs 07:30 ET)
       levered/inverse ETPs as of the prior day: levinv_etfs_pit (from 2026-11-16) else levinv_etfs_asof_v1, via load(asof=today 00:00 ET)
       (tradedesk 11-30, thread-tradedesk-20; same rule as tradedesk short borrow_rule._gen @1866ce9153). Was the static
       levinv_etfs_latest.json, which has no date dimension.
Writes refdata/borrow_rule/<today>.json (write-once per day) and latest.json (LIVE ONLY):
       {generated, borrow_date, src, rule, universe, htb5, levinv}; htb5 = (fee_ibkr_pct else fee_est_pct) >= 5 or both NaN;
       universe/htb5 carry both the ticker and the IBKR symbol forms.
Read rule (desk 20 _load): newest <D>.json with D <= today, at most 4 calendar days old, else fail closed (no new shorts).
For a replay at D: the file named D is the rule as generated 07:30 ET on D.
Also writes refdata/borrow_rule_v1.parquet (dataset borrow_rule_v1), rebuilt each run from the write-once dated files from 2026-11-16
(the first file on the clean borrow_est_v0/daily source): one row per (date, ticker) in universe | levinv, cols date, ticker,
in_universe, htb5, levinv, borrow_date, available_at (UTC) = the file's `generated` stamp (its write time). Blocked for a NEW short on
D = levinv | htb5 | ticker absent on D. Usage: borrow_rule.py"""
import datetime as dt, json, os
from pathlib import Path
from zoneinfo import ZoneInfo
import pandas as pd
B = Path('/mnt/server4_store/zquantum/qf-data/refdata/borrow_est_v0/daily')
R = Path('/mnt/nas/data/code/forks/mcp_polygon/data/refdata'); OUT = R / 'borrow_rule'
now = dt.datetime.now(ZoneInfo('America/New_York')); today = now.date()
if today.weekday() >= 5: print('weekend: nothing to do'); raise SystemExit(0)
if os.environ.get('BR_DRY'): print('BR_DRY: not writing', flush=True)
dates = sorted(p.stem for p in B.iterdir() if p.suffix == '.parquet' and p.stem < str(today))
bd = dates[-1]
b = pd.read_parquet(B / f'{bd}.parquet', columns=['ticker', 'ibkr_symbol', 'fee_ibkr_pct', 'fee_est_pct'])
fee = b.fee_ibkr_pct.fillna(b.fee_est_pct)
h = b[(fee >= 5) | fee.isna()]
names = lambda f: sorted(set(f.ticker.dropna()) | set(f.ibkr_symbol.dropna()))
import sys; sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from load import load
prev = pd.Timestamp(today) - pd.Timedelta(days=1)
def lev_set(d):
    """tickers on the newest levinv snapshot dated <= d, read as of d+1 00:00 ET (rows dated D are visible from D+1 00:00 ET)"""
    at = (d + pd.Timedelta(days=1)).strftime('%Y-%m-%d 00:00')
    s = load('levinv_etfs_pit', cols=['date', 'ticker'], asof=at)[['date', 'ticker']]
    h = load('levinv_etfs_asof_v1', cols=['date', 'ticker'], asof=at)[['date', 'ticker']]
    for f in (s, h): f['date'] = pd.to_datetime(f['date']).dt.tz_localize(None)
    first = s['date'].min() if len(s) else pd.Timestamp.max
    s = pd.concat([h[h['date'] < first], s]); s = s[s['date'] <= d]
    if not len(s): raise SystemExit(f'borrow_rule: no levinv list visible at {at}; not writing (fail closed: readers block new shorts)')
    return set(s[s['date'] == s['date'].max()].ticker)
lev = sorted(lev_set(prev))
d = dict(generated=now.isoformat(timespec='seconds'), borrow_date=bd,
         src=dict(borrow=f'borrow_est_v0/daily/{bd}.parquet', levinv=f'levinv_etfs_pit/_asof_v1 as of {prev.date()}'),
         rule='levinv | fee_ibkr_pct else fee_est_pct >= 5 or both NaN | absent', universe=names(b), htb5=names(h), levinv=lev)
if os.environ.get('BR_DRY'):
    print(f'BR_DRY borrow {bd} universe {len(d["universe"])} htb5 {len(d["htb5"])} levinv {len(lev)}', flush=True); raise SystemExit(0)
OUT.mkdir(exist_ok=True)
day = OUT / f'{today}.json'
targets = [OUT / 'latest.json'] + ([] if day.exists() else [day])   # the dated file is written once (PIT)
for f in targets:
    tmp = f.with_suffix('.tmp'); tmp.write_text(json.dumps(d)); tmp.replace(f)
print(f'borrow_rule: borrow {bd} rows {len(b)} universe {len(d["universe"])} htb5 {len(d["htb5"])} '
      f'(NaN fee {int(fee.isna().sum())}) levinv {len(lev)} -> {[t.name for t in targets]}', flush=True)

V1_FROM = '2026-11-16'
def v1_rows(f):
    j = json.load(open(f)); u, h, l = set(j['universe']), set(j['htb5']), set(j['levinv'])
    t = sorted(u | l)
    return pd.DataFrame({'date': pd.Timestamp(f.stem), 'ticker': t, 'in_universe': [x in u for x in t], 'htb5': [x in h for x in t],
                         'levinv': [x in l for x in t], 'borrow_date': pd.Timestamp(j['borrow_date']),
                         'available_at': pd.Timestamp(j['generated']).tz_convert('UTC')})
fs = sorted(f for f in OUT.glob('????-??-??.json') if f.stem >= V1_FROM)
v1 = pd.concat([v1_rows(f) for f in fs], ignore_index=True)
v1['available_at'] = v1['available_at'].astype('datetime64[ns, UTC]')
pv = R / 'borrow_rule_v1.parquet'
v1.to_parquet(str(pv) + '.tmp', index=False); os.replace(str(pv) + '.tmp', pv)
print(f'borrow_rule_v1: {len(fs)} days {v1.date.min().date()}..{v1.date.max().date()} rows {len(v1)}', flush=True)
