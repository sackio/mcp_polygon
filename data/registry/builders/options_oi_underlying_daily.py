#!/usr/bin/env python3
"""options_oi_underlying_daily_v1: daily options open interest summed per underlying -> data/refdata/options_oi_underlying_daily_v1.parquet.
Source: Massive REST /options/v1/open-interest?date=D (all contracts for D, ~1.26M rows / 26 pages / ~10 s per day, measured 2024-01-02).
Columns: date, underlying, call_oi, put_oi, total_oi, n_contracts, n_contracts_oi (contracts with OI > 0), available_at.
As-of (measured 2026-11-21): the REST figure for date D equals our 08:00 ET pre-open snapshot captured on D (options_oi_snapshot_v1,
oi_session D-1) on 30/30 AAPL contracts, and matches none of D-1's figures. It is OCC's overnight OI from the D-1 close, so
available_at = D 08:00 ET.
underlying = the vendor's underlying_ticker (weekly and adjusted roots folded in: SPXW -> SPX, AMCR1 -> AMCR).
The underlying_ticker= query filter is IGNORED by the vendor (measured 11-21), so whole days are pulled and grouped here.
Incremental: only sessions (XNYS) after the newest date in the file, starting 2024-01-02. Usage: [--start 2024-01-02] [--end D]
Last line starts 'options_oi_underlying_daily'."""
import os, sys, time, argparse, datetime as dt, requests, pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = R + 'data/refdata/options_oi_underlying_daily_v1.parquet'
K = [l.split('=', 1)[1].strip() for l in open(R + '.env') if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]
U = 'https://api.massive.com/options/v1/open-interest'
S = requests.Session()


def get(url, params):
    for i in range(5):
        try:
            r = S.get(url, params=params, timeout=120)
            if r.status_code == 200: return r.json()
            if r.status_code in (401, 403): raise SystemExit(f'options_oi_underlying_daily: HTTP {r.status_code} {r.text[:200]}')
        except requests.RequestException: pass
        time.sleep(5 * (i + 1))
    raise SystemExit(f'options_oi_underlying_daily: {url} failed 5x')


def day(d):
    url, p, parts = U, {'date': d, 'limit': 50000, 'apiKey': K}, []
    while url:
        j = get(url, p)
        x = pd.DataFrame(j.get('results') or [], columns=['underlying_ticker', 'contract_type', 'open_interest'])
        if len(x): parts.append(x)
        url, p = j.get('next_url'), {'apiKey': K}
    if not parts: return None
    x = pd.concat(parts, ignore_index=True)
    x['open_interest'] = pd.to_numeric(x.open_interest, errors='coerce').fillna(0).astype('int64')
    g = x.groupby('underlying_ticker')
    o = pd.DataFrame({'call_oi': x.open_interest.where(x.contract_type == 'call', 0).groupby(x.underlying_ticker).sum(),
                      'put_oi': x.open_interest.where(x.contract_type == 'put', 0).groupby(x.underlying_ticker).sum(),
                      'total_oi': g.open_interest.sum(), 'n_contracts': g.size(),
                      'n_contracts_oi': (x.open_interest > 0).groupby(x.underlying_ticker).sum()}).reset_index()
    o = o.rename(columns={'underlying_ticker': 'underlying'})
    o.insert(0, 'date', d)
    o['available_at'] = pd.Timestamp(d + ' 08:00', tz='America/New_York').tz_convert('UTC')
    return o


def main():
    a = argparse.ArgumentParser(); a.add_argument('--start', default='2024-01-02'); a.add_argument('--end', default=None); a = a.parse_args()
    import pandas_market_calendars as mcal
    end = a.end or dt.date.today().isoformat()
    old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
    start = max(a.start, (pd.Timestamp(old.date.max()) + pd.Timedelta(days=1)).strftime('%Y-%m-%d')) if old is not None else a.start
    days = [x.strftime('%Y-%m-%d') for x in mcal.get_calendar('XNYS').valid_days(start, end)]
    new, empty, t = [], [], time.time()
    for i, d in enumerate(days):
        o = day(d)
        (new.append(o) if o is not None else empty.append(d))
        if new and (i % 50 == 49 or i == len(days) - 1):   # checkpoint every 50 days
            frame = pd.concat(([old] if old is not None else []) + new, ignore_index=True).drop_duplicates(['date', 'underlying'], keep='last')
            frame.sort_values(['date', 'underlying']).to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
            print(f'  {d} {i + 1}/{len(days)} {round(time.time() - t)}s', flush=True)
    f = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame(columns=['date'])
    print(f'options_oi_underlying_daily {len(f)} rows {f.date.nunique()} days {f.date.min()}..{f.date.max()} new_days {len(new)} empty_days {empty[-5:]}')


if __name__ == '__main__':
    main()
