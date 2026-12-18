#!/usr/bin/env python3
"""options_oi_underlying_v2: daily options open interest per underlying from Massive GET /options/v1/open-interest/underlying
(OPRA, every root on the underlying incl. weekly/adjusted roots, calls and puts split) -> data/refdata/options_oi_underlying_v2.parquet.
Columns: date (YYYY-MM-DD, the vendor's date), underlying (vendor ticker verbatim: indexes are SPX, VIX, NDX, RUT, not I:SPX),
call_oi, put_oi, total_oi, available_at (UTC), stamp ('fetch' | 'rule'), fetched_at (UTC).
date D: the vendor's date D equals our own 08:00 ET snapshot captured on D (options_oi_underlying_daily_v1 date D, OCC OI from the
close of session D-1): measured 12-10 on 14 underlyings exact or within 6 contracts, SPY 12-16..12-18 within 6.
Vendor history from 2022-09-01 (docs). Unlike the per-contract /options/v1/open-interest (drops whole chains, measured 11-21),
the rollup was complete for SPY/QQQ/SPX on 2025-06-02..13 (measured 12-18).
Stamping: a date fetched before D+1 00:00 ET gets available_at = max(D 08:00 ET, fetch time), stamp 'fetch'. A date first fetched
later (history) gets the rule stamp D 10:00 ET, stamp 'rule' = this builder's own 09:10 ET run landing with margin (quantum-reviewer
09cee59: the rule must not precede our own live serve; the 09:10 run's v1 step landed 09:13:37 ET on 12-18, the v2 step follows it).
Rule rows are re-stamped from their date on every run, so a later change of RULE_H applies to the whole file.
Append-only, first write kept: a written (date, underlying) row is never rewritten. A date is written only when its row count is
>= 80% of the median of the last 20 written dates (a partial publish waits for the next run). Weekdays on xnys_closures.txt are
skipped; a weekday older than 5 days that returns nothing is recorded in <OUT>.empty.json and not asked again.
Key: MASSIVE_/POLYGON_API_KEY in this repo's .env (never printed). Usage: options_oi_underlying_v2.py [--from YYYY-MM-DD] [--max-days N]
Last line starts 'options_oi_underlying_v2'."""
import os, re, sys, json, time, datetime as dt, requests, pandas as pd
from zoneinfo import ZoneInfo
R = '/mnt/nas/data/code/forks/mcp_polygon/'
sys.path.insert(0, R + 'data/registry/builders'); import _atomic  # noqa: F401  (.part + os.replace on to_parquet)
OUT = R + 'data/refdata/options_oi_underlying_v2.parquet'; EMPTY = OUT + '.empty.json'
KEY = re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)', open(R + '.env').read(), re.M).group(1)
ET = ZoneInfo('America/New_York'); RULE_H = 10; URL = 'https://api.massive.com/options/v1/open-interest/underlying'
CLOSED = {l.strip() for l in open(R + 'data/registry/xnys_closures.txt') if l[:1].isdigit()}
a = sys.argv[1:]; FROM = a[a.index('--from') + 1] if '--from' in a else '2022-09-01'
MAXD = int(a[a.index('--max-days') + 1]) if '--max-days' in a else 100000
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY


def get(url, params=None):
    for k in range(6):
        try:
            r = S.get(url, params=params, timeout=60)
            if r.status_code == 200: return r.json()
            if r.status_code in (429, 500, 502, 503, 504): time.sleep(2 ** k); continue
            raise SystemExit(f'options_oi_underlying_v2 ERR HTTP {r.status_code} {r.text[:200]}')
        except requests.RequestException: time.sleep(2 ** k)
    raise SystemExit('options_oi_underlying_v2 ERR retries exhausted')


def pull(d):
    rows, j = [], get(URL, {'date': d, 'limit': 50000})
    while True:
        rows += j.get('results') or []
        if not j.get('next_url'): return rows
        j = get(j['next_url'])


old = pd.read_parquet(OUT, columns=['date', 'stamp', 'available_at']) if os.path.exists(OUT) else pd.DataFrame()   # light read; full read only to write
empty = set(json.load(open(EMPTY))) if os.path.exists(EMPTY) else set()
have = set(old.date) if len(old) else set()
now = pd.Timestamp.now(tz='UTC'); today = now.tz_convert(ET).date()
todo = [d.strftime('%Y-%m-%d') for d in pd.bdate_range(FROM, today)]
todo = [d for d in todo if d not in have and d not in CLOSED and d not in empty][:MAXD]
counts = old.groupby('date').size().sort_index() if len(old) else pd.Series(dtype=int)
new, skipped = [], []
for d in todo:
    rows = pull(d); t = pd.Timestamp.now(tz='UTC')
    D = pd.Timestamp(d).tz_localize(ET)
    if not rows:
        if (today - D.date()).days > 5: empty.add(d)
        skipped.append(d); continue
    ref = counts.tail(20).median() if len(counts) else 0
    if ref and len(rows) < 0.8 * ref: skipped.append(d); print(f'partial {d} {len(rows)} < 0.8*{ref:.0f}'); continue
    f = pd.DataFrame(rows).rename(columns={'underlying_ticker': 'underlying', 'open_interest': 'total_oi',
                                          'open_interest_calls': 'call_oi', 'open_interest_puts': 'put_oi'})
    live = t < (D + pd.Timedelta(days=1))
    f['available_at'] = max(D + pd.Timedelta(hours=8), t).tz_convert('UTC') if live else (D + pd.Timedelta(hours=RULE_H)).tz_convert('UTC')
    f['stamp'] = 'fetch' if live else 'rule'; f['fetched_at'] = t; f['date'] = d
    f = f.drop_duplicates(['date', 'underlying'])[['date', 'underlying', 'call_oi', 'put_oi', 'total_oi', 'available_at', 'stamp', 'fetched_at']]
    new.append(f); counts.loc[d] = len(f); counts = counts.sort_index()
    if len(new) % 50 == 0: print('progress', d, sum(map(len, new)), flush=True)
restamped = 0
if len(old):
    rule = old.stamp == 'rule'
    u = pd.Index(old.date[rule].unique())   # ~1,100 dates, not 6.3M parses
    m = pd.Series((pd.to_datetime(u, format='%Y-%m-%d').tz_localize(ET) + pd.Timedelta(hours=RULE_H)).tz_convert('UTC'), index=u)
    want = old.date[rule].map(m).astype('datetime64[us, UTC]')
    restamped = int((old.loc[rule, 'available_at'] != want).sum())
    if restamped: old.loc[rule, 'available_at'] = want
if new or restamped:
    if len(old):
        full = pd.read_parquet(OUT); full['available_at'] = old['available_at'].values; old = full
    out = pd.concat([old] + new, ignore_index=True) if len(old) else pd.concat(new, ignore_index=True)
    out = out.drop_duplicates(['date', 'underlying'], keep='first').sort_values(['date', 'underlying']).reset_index(drop=True)
    for c in ('call_oi', 'put_oi', 'total_oi'): out[c] = out[c].astype('int64')
    for c in ('available_at', 'fetched_at'): out[c] = pd.to_datetime(out[c], utc=True).astype('datetime64[us, UTC]')
    out.to_parquet(OUT, index=False)
else: out = old
json.dump(sorted(empty), open(EMPTY + '.tmp', 'w')); os.replace(EMPTY + '.tmp', EMPTY)
n = len(out)
print(f'options_oi_underlying_v2 {n} rows {out.date.nunique() if n else 0} days '
      f'{out.date.min() if n else "-"}..{out.date.max() if n else "-"} new_days={len(new)} restamped={restamped} skipped={len(skipped)} {skipped[-5:]}')
