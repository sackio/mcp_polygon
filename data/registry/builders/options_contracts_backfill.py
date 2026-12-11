#!/usr/bin/env python3
"""options_contracts_backfill: history for massive_rest_option_contracts before its 2026-11-30 capture start (quantum-data p0nh,
plan:P20), so asof:CONTRACT:shares_per_contract has a value for contracts that expired before then.
Input: quantum-data's /mnt/nas/data/quantum/lab/opra_nonstd_tickers.parquet (ticker, root, first_date, last_date).
Request per contract: /v3/reference/options/contracts/{ticker}?as_of={first_date}.
Out: data/refdata/options_contracts/_backfill/shard=<i>/chunk-<k>.parquet, schema columns plus as_of, found, http,
  source='REST', tag='REST-ASOF-UNVERIFIED', basis='vendor_as_of_backfill', pulled_at (UTC, = known_at).
⚠️ as_of is Massive's reconstruction today, not a capture taken then; rows are known from pulled_at, never earlier.
Resumable: tickers already in this shard's chunks are skipped. Shard = JOB_COMPLETION_INDEX of SHARDS (Indexed k8s Job).
Usage: SHARDS=4 JOB_COMPLETION_INDEX=0 options_contracts_backfill.py [--threads 4] [--limit N]"""
import argparse, datetime as dt, glob, json, os, re, time, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
ap = argparse.ArgumentParser(); ap.add_argument('--threads', type=int, default=4); ap.add_argument('--limit', type=int); ap.add_argument('--chunk', type=int, default=5000); ap.add_argument('--check', action='store_true')
ap.add_argument('--src', default='/mnt/nas/data/quantum/lab/opra_nonstd_tickers.parquet'); ap.add_argument('--out', default=os.environ.get('OUT_DIR') or R + 'data/refdata/options_contracts/_backfill/')
a = ap.parse_args()
if a.check:   # RED (navigator 12-10): a row with as_of > t is not visible at t; a found=False row is never visible
    d = pd.concat([pd.read_parquet(f, columns=['as_of', 'found', 'visible_at']) for f in glob.glob(os.path.join(a.out, 'shard=*/chunk-*.parquet'))])
    for t in pd.date_range('2014-07-01', '2026-12-01', freq='97D', tz='UTC'):
        v = d[d.visible_at <= t]; assert v.found.all() and (pd.to_datetime(v.as_of) <= t.tz_localize(None).normalize()).all(), t
    assert d.visible_at.isna().eq(~d.found).all(); print('check PASS', len(d)); raise SystemExit(0)
N = int(os.environ.get('SHARDS', '1')); I = int(os.environ.get('JOB_COMPLETION_INDEX', '0'))
od = os.path.join(a.out, f'shard={I}/'); os.makedirs(od, exist_ok=True)
t = pd.read_parquet(a.src, columns=['ticker', 'first_date']).drop_duplicates('ticker').sort_values('ticker').reset_index(drop=True)
t = t[t.index % N == I]
done = set()
for f in glob.glob(od + 'chunk-*.parquet'): done |= set(pd.read_parquet(f, columns=['ticker']).ticker)
t = t[~t.ticker.isin(done)]
if a.limit: t = t.head(a.limit)
k = len(glob.glob(od + 'chunk-*.parquet'))
print(f'shard {I}/{N}: {len(t)} to pull, {len(done)} done, chunk {k}', flush=True)
COLS = ['ticker', 'underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract', 'primary_exchange', 'cfi']
def get(tk, asof):
    u = f'https://api.massive.com/v3/reference/options/contracts/{tk}?as_of={asof}&apiKey={K}'
    for i in range(6):
        try:
            r = json.load(urllib.request.urlopen(u, timeout=60)).get('results') or {}
            return dict({c: r.get(c) for c in COLS}, ticker=tk, as_of=asof, found=bool(r), http=200)
        except urllib.error.HTTPError as e:
            if e.code in (400, 404): return dict({c: None for c in COLS}, ticker=tk, as_of=asof, found=False, http=e.code)
            if e.code == 403 or i == 5: raise RuntimeError(f'{tk} HTTP {e.code}') from None
        except Exception:
            if i == 5: raise
        time.sleep(5 * (i + 1))
def flush(rows):
    global k
    if not rows: return
    df = pd.DataFrame(rows); df['shares_per_contract'] = df.shares_per_contract.astype('Int64'); df['strike_price'] = df.strike_price.astype('float64')
    df['source'] = 'REST'; df['tag'] = 'REST-ASOF-UNVERIFIED'; df['basis'] = 'vendor_as_of_backfill'
    # quantum-navigator ruling (b) 12-10: MODELLED visible_at = as_of 00:00 ET for found rows; found=False never served (NaT)
    df['visible_at'] = pd.to_datetime(df.as_of).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype('datetime64[us, UTC]').where(df.found); df['stamp'] = 'MODELLED'
    f = od + f'chunk-{k:05d}.parquet'; df.to_parquet(f + '.part', index=False); os.replace(f + '.part', f); k += 1
    print(f'chunk {k-1}: {len(df)} rows, found {int(df.found.sum())}', flush=True)
rows = []; t0 = time.time()
with ThreadPoolExecutor(a.threads) as ex:
    for r in ex.map(lambda x: dict(get(*x), pulled_at=dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')), zip(t.ticker, t.first_date.astype(str))):
        rows.append(r)
        if len(rows) >= a.chunk: flush(rows); rows = []
flush(rows)
print(f'shard {I} done {len(t)} in {time.time()-t0:.0f}s', flush=True)
