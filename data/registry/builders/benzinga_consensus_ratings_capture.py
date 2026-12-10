#!/usr/bin/env python3
"""benzinga_consensus_ratings_capture: daily first-seen snapshot of Benzinga analyst consensus per ticker (navigator 0b570539 12-06,
Ben #quantum-navigator 00:05Z "bring analyst data in", plan:P20). /benzinga/v1/consensus-ratings/{ticker} is current state only
(no history, no bulk form), so each run asks it for every ticker Benzinga rated in the last 365 days (benzinga_ratings_full)
and writes the whole answer as one capture.
Output: data/refdata/benzinga_consensus_ratings_v1/<capture date UTC>.parquet, one file per run, never rewritten.
  cols: ticker, ratings_contributors, price_target_contributors, strong_buy/buy/hold/sell/strong_sell_ratings,
        consensus_price_target, low_price_target, high_price_target, consensus_rating_value, consensus_rating,
        captured_at (this ticker's request time, UTC), landed_at (file readable; rename held until the clock passes it)
A ticker with no consensus (empty results) is absent from that capture. Gate replay on landed_at; a read at t takes, per ticker,
the newest capture with landed_at <= t. Run by the massive-loop Deployment (jobs.tsv benzinga_consensus_ratings). Last line starts 'consensus'."""
import os, sys, time, requests, pandas as pd

REPO = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..')
REF = os.path.join(REPO, 'data', 'refdata')
D = os.path.join(REF, 'benzinga_consensus_ratings_v1')
K = [l.split('=', 1)[1].strip() for l in open(os.path.join(REPO, '.env')) if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]

r = pd.read_parquet(os.path.join(REF, 'benzinga_ratings_full.parquet'), columns=['ticker', 'date'])
cut = (pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=365)).strftime('%Y-%m-%d')
tickers = sorted(t for t in r[r.date.astype(str) >= cut].ticker.dropna().astype(str).unique() if t)
s = requests.Session(); s.headers['Authorization'] = 'Bearer ' + K
rows, err = [], 0
for t in tickers:
    for i in range(3):
        try:
            x = s.get(f'https://api.massive.com/benzinga/v1/consensus-ratings/{t}', timeout=30)
            if x.status_code == 429: time.sleep(5 * (i + 1)); continue
            if x.status_code == 404: break
            x.raise_for_status()
            now = pd.Timestamp.now(tz='UTC').floor('s')
            for o in x.json().get('results') or []:
                rows.append({**o, 'ticker': o.get('ticker') or t, 'captured_at': now})
            break
        except Exception:
            time.sleep(2 * (i + 1))
    else:
        err += 1
    time.sleep(0.2)
if not rows: raise SystemExit(f'consensus: 0 rows from {len(tickers)} tickers (errors {err})')
os.makedirs(D, exist_ok=True)
d = pd.DataFrame(rows)
out = os.path.join(D, pd.Timestamp.now(tz='UTC').strftime('%Y-%m-%d') + '.parquet')
if os.path.exists(out):   # a second run the same UTC day appends as a later capture; never rewrites earlier rows
    d = pd.concat([pd.read_parquet(out).drop(columns=['landed_at']).assign(_old=True), d.assign(_old=False)], ignore_index=True)
while True:
    land = pd.Timestamp.now(tz='UTC').ceil('s') + pd.Timedelta(seconds=20)
    z = d.copy()
    if '_old' in z.columns:
        old = pd.read_parquet(out)[['landed_at']].landed_at
        # 12-10 (quantum-data): .values dropped the tz, so a same-day second run wrote a tz-NAIVE column (12-07). Always UTC.
        z['landed_at'] = pd.Series(land, index=z.index).where(~z._old.astype(bool), pd.Series(pd.to_datetime(old.values, utc=True), index=z.index[z._old.astype(bool)]))
        z = z.drop(columns=['_old'])
    else:
        z['landed_at'] = land
    z['landed_at'] = pd.to_datetime(z['landed_at'], utc=True)
    z.to_parquet(out + '.part', index=False)
    if pd.Timestamp.now(tz='UTC') < land: break
time.sleep(max(0.0, (land - pd.Timestamp.now(tz='UTC')).total_seconds()) + 0.5)
os.replace(out + '.part', out); os.utime(out, None)
print('consensus', pd.Timestamp.now(tz='UTC').strftime('%Y-%m-%dT%H:%M:%SZ'), 'tickers', len(tickers), 'rows', len(rows), 'errors', err, 'file', os.path.basename(out))
sys.stdout.flush(); sys.stderr.flush(); os._exit(0)
