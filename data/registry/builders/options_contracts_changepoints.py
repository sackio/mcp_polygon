#!/usr/bin/env python3
"""options_contracts_changepoints: deliverable change points for the vendor as_of backfill (quantum-reviewer 12-10 note on 650
shares_per_contract disagreements; massive PROMISE 3a605907, plan:P20). An adjusted contract is re-adjusted by later corporate actions
(measured: SOXS1 5 -> 100 mid-2026, ASST1 2105 -> 106, MSTU1 10 -> 1), so one as_of=first_date value goes stale.
Per backfill contract (found=True): pull as_of = end = min(expiration, 2026-12-10). If any contract field differs from
the first-day value, binary-search the first day D where it differs and record that version (as_of = D). Repeats from D to end until the
values match, so several changes are all found (a change that reverts inside one search interval is not seen).
Out: data/refdata/options_contracts/_changepoints/shard=<i>/chunk-<k>.parquet, same columns as the backfill chunks (+ visible_at =
as_of 00:00 ET, stamp MODELLED, basis vendor_as_of_changepoint). Resumable per shard. Shard = JOB_COMPLETION_INDEX of SHARDS."""
import argparse, datetime as dt, glob, json, os, re, time, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
ap = argparse.ArgumentParser(); ap.add_argument('--threads', type=int, default=4); ap.add_argument('--limit', type=int); ap.add_argument('--chunk', type=int, default=5000)
ap.add_argument('--src', default='/mnt/nas/data/quantum/lab/opra_nonstd_tickers.parquet'); ap.add_argument('--out', default=os.environ.get('OUT_DIR') or R + 'data/refdata/options_contracts/_changepoints/')
ap.add_argument('--only', help='comma list of tickers (test)')
a = ap.parse_args()
N = int(os.environ.get('SHARDS', '1')); I = int(os.environ.get('JOB_COMPLETION_INDEX', '0'))
BF = R + 'data/refdata/options_contracts/_backfill/'
COLS = ['ticker', 'underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract', 'primary_exchange', 'cfi']
CMP = ['underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract']
bf = []
for sh in range(2):
    k = 0
    while os.path.exists(BF + f'shard={sh}/chunk-{k:05d}.parquet'): bf.append(pd.read_parquet(BF + f'shard={sh}/chunk-{k:05d}.parquet')); k += 1
bf = pd.concat(bf, ignore_index=True); assert len(bf) == 179418, len(bf)
bf = bf[bf.found].merge(pd.read_parquet(a.src, columns=['ticker', 'last_date']), on='ticker', how='left')
# end = min(expiration, 2026-12-10): a contract stays listed (and holdable) after its last OPRA print; 362 changes fell in that gap (12-11)
bf['end'] = pd.concat([pd.to_datetime(bf.expiration_date), pd.Series(pd.Timestamp('2026-12-10'), index=bf.index)], axis=1).min(axis=1).dt.date.astype(str)
bf = bf[bf.end > bf.as_of].sort_values('ticker').reset_index(drop=True)
if a.only: bf = bf[bf.ticker.isin(a.only.split(','))]
bf = bf[bf.index % N == I] if not a.only else bf
od = os.path.join(a.out, f'shard={I}/'); os.makedirs(od, exist_ok=True)
done = set()
for f in glob.glob(od + 'chunk-*.parquet'): done |= set(pd.read_parquet(f, columns=['src_ticker']).src_ticker)
bf = bf[~bf.ticker.isin(done)]
if a.limit: bf = bf.head(a.limit)
k = len(glob.glob(od + 'chunk-*.parquet')); calls = [0]
print(f'shard {I}/{N}: {len(bf)} contracts to check, {len(done)} done', flush=True)
def get(tk, d):
    u = f'https://api.massive.com/v3/reference/options/contracts/{tk}?as_of={d}&apiKey={K}'
    for i in range(6):
        try:
            calls[0] += 1; r = json.load(urllib.request.urlopen(u, timeout=60)).get('results') or {}
            return {c: r.get(c) for c in COLS} if r else None
        except urllib.error.HTTPError as e:
            if e.code in (400, 404): return None
            if e.code == 403 or i == 5: raise RuntimeError(f'{tk} HTTP {e.code}') from None
        except Exception:
            if i == 5: raise
        time.sleep(5 * (i + 1))
def _n(c, x):
    if x is None or (isinstance(x, float) and x != x): return None
    if c == 'strike_price': return round(float(x), 6)
    if c == 'shares_per_contract': return int(x)
    return str(x)
key = lambda v: None if v is None else tuple(_n(c, v.get(c)) for c in CMP)
def scan(row):
    """-> list of version dicts (as_of = first day the value differs from the previous version). Always ends with a marker row."""
    tk = row.ticker; cur = {c: row[c] for c in COLS}; lo = dt.date.fromisoformat(row.as_of); end = dt.date.fromisoformat(row.end); out = []
    while lo < end:
        ve = get(tk, end.isoformat())
        if ve is None: ve = next((v for v in (get(tk, x.date().isoformat()) for x in pd.bdate_range(end - dt.timedelta(days=10), end)[::-1]) if v is not None), None)
        if key(ve) == key(cur) or ve is None: break
        # 12-11: the vendor 404s as_of on weekends/holidays; a None there must not read as a change. Search weekdays only, and a
        # None midpoint steps forward to the next answering weekday before comparing.
        days = [x.date() for x in pd.bdate_range(lo, end)]
        ia, ib = 0, len(days) - 1                          # value at days[ia] == cur, at days[ib] != cur
        while ib - ia > 1:
            im = (ia + ib) // 2; vm = None; j = im
            while vm is None and j < ib: vm = get(tk, days[j].isoformat()); j += 0 if vm is not None else 1
            if vm is None or key(vm) != key(cur): ib = im if vm is None else j
            else: ia = j
        b_ = days[ib]; vb = get(tk, b_.isoformat())
        while vb is None and ib < len(days) - 1: ib += 1; b_ = days[ib]; vb = get(tk, b_.isoformat())   # landed on a holiday (UVIX3 07-03): next answering weekday
        if vb is None or key(vb) == key(cur): break
        out.append(dict(vb, ticker=tk, as_of=b_.isoformat())); cur = vb; lo = b_
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')
    return [dict(o, src_ticker=tk, pulled_at=now, found=True) for o in out] + [dict({c: None for c in COLS}, ticker=None, as_of=None, src_ticker=tk, pulled_at=now, found=False)]
def flush(rows):
    global k
    if not rows: return
    df = pd.DataFrame(rows); df['shares_per_contract'] = df.shares_per_contract.astype('Int64'); df['strike_price'] = pd.to_numeric(df.strike_price).astype('float64')
    df['source'] = 'REST'; df['tag'] = 'REST-ASOF-UNVERIFIED'; df['basis'] = 'vendor_as_of_changepoint'; df['stamp'] = 'MODELLED'
    df['visible_at'] = pd.to_datetime(df.as_of).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype('datetime64[us, UTC]')
    f = od + f'chunk-{k:05d}.parquet'; df.to_parquet(f + '.part', index=False); os.replace(f + '.part', f); k += 1
    print(f'chunk {k-1}: {len(df)} rows, change points {int(df.found.sum())}, calls {calls[0]}', flush=True)
rows = []; t0 = time.time(); n = 0
with ThreadPoolExecutor(a.threads) as ex:
    for r in ex.map(scan, [r for _, r in bf.iterrows()]):
        rows += r; n += 1
        if n % a.chunk == 0: flush(rows); rows = []
flush(rows)
print(f'shard {I} done {n} contracts in {time.time()-t0:.0f}s, calls {calls[0]}', flush=True)
