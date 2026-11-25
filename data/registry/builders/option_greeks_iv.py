#!/usr/bin/env python3
"""option_greeks_iv_v1: Massive REST /options/v1/analytics (Historical Greeks & IV, docs page added 2026-11; Ben GO a15 11-23)
-> /mnt/overflow/massive/option_greeks_iv/YYYY/YYYY-MM-DD.parquet, one file per trading date D, written once (atomic).

Every listed US option contract per day: delta gamma theta vega rho, implied_volatility (binomial, american/european), and the
solver inputs (option_price = NBBO mid at quote_timestamp, bid, ask, underlying_price at underlying_timestamp, risk_free_rate,
dividend_yield), plus open_interest (as published the morning of D, i.e. prior session's close) and volume (contracts traded on D).
Snapshot is 15:45 ET (12:45 ET on early-close days). Vendor history starts 2022-09-01.

PIT: quote_timestamp / underlying_timestamp are the instants the inputs were observed, BUT the row is not knowable then: the vendor
publishes end-of-day at an unmeasured time. available_at = fetched_at for dates captured by the daily run (measured, conservative);
backfilled dates (fetched days or more after D) carry available_at = NULL and available_at_basis='backfill' -> refuse in as-of
replay until the publish time is measured (registry entry says so). volume is for the whole session D (after 15:45): known at close.

Completeness (the sibling /options/v1/open-interest silently drops whole chains, measured 11-21): a date is written only if paging
ran to the end (no next_url) and n_underlyings >= 0.85 x the median of the last 10 written dates; otherwise <D>.incomplete.json is
written beside it and the date is retried next run.
Usage: option_greeks_iv.py [--from 2022-09-01] [--to YYYY-MM-DD] [--shard i/n] [--max-days N]. Key from this repo's .env (never
printed). Last line starts 'option_greeks_iv'."""
import argparse, glob, json, os, re, sys, time
import pandas as pd, pyarrow as pa, pyarrow.parquet as pq, requests

R = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = os.environ.get('OGI_OUT', '/mnt/overflow/massive/option_greeks_iv/')
KEY = re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)', open(R + '.env').read(), re.M).group(1)
URL = 'https://api.massive.com/options/v1/analytics'
FLOAT = ['strike_price', 'option_price', 'bid', 'ask', 'underlying_price', 'risk_free_rate', 'dividend_yield', 'delta', 'gamma',
         'theta', 'vega', 'rho', 'implied_volatility']
INT = ['open_interest', 'volume', 'quote_timestamp', 'underlying_timestamp']
STR = ['ticker', 'root', 'underlying_ticker', 'contract_type', 'expiration_date', 'date', 'model', 'exercise_style']


def sessions(lo, hi):
    t = pq.read_table(R + 'data/refdata/stock_day_aggs_unadj.parquet', columns=['date'], filters=[('ticker', '=', 'SPY')]).to_pandas()
    d = sorted({str(x)[:10] for x in t.date})
    return [x for x in d if lo <= x <= hi]


SCHEMA = pa.schema([(c, pa.string()) for c in STR] + [(c, pa.float64()) for c in FLOAT] + [(c, pa.int64()) for c in INT]
                   + [('fetched_at', pa.timestamp('us', tz='UTC')), ('available_at', pa.timestamp('us', tz='UTC')),
                      ('available_at_basis', pa.string())])


def _int(v):
    if isinstance(v, bool) or v is None: return None
    if isinstance(v, int): return v
    try: return int(v) if str(v).lstrip('-').isdigit() else (int(v) if isinstance(v, float) and v.is_integer() else None)
    except (TypeError, ValueError): return None


def page_table(rows, fetched, live):
    f = pd.DataFrame(rows)
    for c in FLOAT + INT + STR:
        if c not in f: f[c] = None
    for c in FLOAT: f[c] = pd.to_numeric(f[c], errors='coerce').astype('float64')
    # reviewer 11-25: ns timestamps lost ~100 ns through float64 (DataFrame fills a missing key with NaN -> float column). Read ints from the raw rows.
    for c in INT: f[c] = pd.array([_int(r.get(c)) for r in rows], dtype='Int64')
    for c in STR: f[c] = f[c].astype('string')
    f = f[STR + FLOAT + INT]
    f['fetched_at'] = fetched
    f['available_at'] = fetched if live else pd.NaT
    f['available_at'] = pd.to_datetime(f['available_at'], utc=True)
    f['available_at_basis'] = 'fetched_at' if live else 'backfill'
    return pa.Table.from_pandas(f, schema=SCHEMA, preserve_index=False)


def fetch_day(s, d, part, fetched, live):
    """Streams every page straight into `part` (peak memory = one page). Returns (pages, rows, n_underlyings, n_iv_null) or None."""
    url, params, pages, rows, und, ivnull, w = URL, {'date': d, 'limit': 50000}, 0, 0, set(), 0, None
    try:
        while url:
            for k in range(6):
                try:
                    r = s.get(url, params=params, timeout=120)
                    if r.status_code == 200: break
                    if 400 <= r.status_code < 500 and r.status_code != 429:
                        sys.exit(f'option_greeks_iv FATAL http {r.status_code} on {d}: {r.text[:200]}')
                except requests.RequestException:
                    pass
                time.sleep(2 ** k)
            else:
                return None
            j = r.json(); pages += 1
            res = j.get('results') or []
            if res:
                t = page_table(res, fetched, live)
                if w is None: w = pq.ParquetWriter(part, SCHEMA, compression='zstd')
                w.write_table(t); rows += t.num_rows
                und.update(x for x in t.column('underlying_ticker').to_pylist() if x)
                ivnull += t.column('implied_volatility').null_count
            url, params = j.get('next_url'), None
    finally:
        if w is not None: w.close()
    return pages, rows, len(und), ivnull


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--from', dest='lo', default='2022-09-01'); ap.add_argument('--to', dest='hi', default=None)
    ap.add_argument('--shard', default='0/1'); ap.add_argument('--max-days', type=int, default=0)
    a = ap.parse_args()
    i, n = map(int, a.shard.split('/'))
    today = str(pd.Timestamp.now(tz='America/New_York').date())
    hi = a.hi or today
    days = [d for d in sessions(a.lo, hi) if d < today]            # D's file is published after D's close; never fetch today
    have = {os.path.basename(p)[:10] for p in glob.glob(OUT + '*/*.parquet')}
    todo = [d for k, d in enumerate(days) if k % n == i and d not in have]   # shard on the fixed date list, never on what is left
    if a.max_days: todo = todo[:a.max_days]
    s = requests.Session(); s.headers['Authorization'] = 'Bearer ' + KEY
    wrote = bad = 0; t0 = time.time()
    for d in todo:
        t1 = time.time(); fetched = pd.Timestamp.now(tz='UTC')
        live = (fetched.tz_convert('America/New_York').normalize() - pd.Timestamp(d, tz='America/New_York')).days <= 4
        os.makedirs(OUT + d[:4], exist_ok=True); base = f'{OUT}{d[:4]}/{d}'; part = base + '.parquet.part'
        got = fetch_day(s, d, part, fetched, live)
        recent = sorted(glob.glob(OUT + '*/*.meta.json'))[-10:]
        med = pd.Series([json.load(open(p))['n_underlyings'] for p in recent]).median() if recent else 0
        pages, rows, nu, ivn = got or (0, 0, 0, 0)
        if not got or not rows or (med and nu < 0.85 * med):
            json.dump({'date': d, 'pages': pages, 'rows': rows, 'n_underlyings': nu, 'median_recent': med,
                       'checked_at': fetched.isoformat()}, open(base + '.incomplete.json', 'w')); bad += 1
            if os.path.exists(part): os.remove(part)
            print('incomplete', d, pages, rows, nu, med, flush=True); continue
        os.replace(part, base + '.parquet')
        json.dump({'date': d, 'pages': pages, 'rows': rows, 'n_underlyings': nu, 'n_iv_null': ivn,
                   'fetched_at': fetched.isoformat(), 'seconds': round(time.time() - t1, 1)}, open(base + '.meta.json', 'w'))
        if os.path.exists(base + '.incomplete.json'): os.remove(base + '.incomplete.json')
        wrote += 1
        print(d, rows, 'rows', nu, 'und', pages, 'pages', round(time.time() - t1), 's', flush=True)
    print(f'option_greeks_iv shard={a.shard} todo={len(todo)} wrote={wrote} incomplete={bad} seconds={round(time.time() - t0)}')


if __name__ == '__main__':
    main()
