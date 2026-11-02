"""earnings_implied_move_1545_nbbo: REST /v3/quotes NBBO (last quote at or before 15:45:00 ET) for the call+put legs of the
strict-clean subset of earnings_implied_move_1545, at ENTRY (day_n=0 = quote_date) and EXIT (day_n=1 = reaction_date).
Subset (thread-tradedesk-111): priced; stale_call/put/spot all False; both day_n=1 legs bar1545_stale False; |k_dist_pct|<=0.05; dte<=30;
quote_date >= 2022-03-01 (options quotes on this account start ~2022-03). Resumable: raw answers cached in refdata/_cache_earn_im1545_nbbo.jsonl.
-> refdata/earnings_implied_move_1545_nbbo.parquet (one row per eid x leg x day_n).  usage: earnings_implied_move_1545_nbbo.py [--workers=N] [--v2]
--v2 (thread-tradedesk-111, 10-31): drops the day_n=1-fresh condition (fresh ENTRY only), adds bool exit_fresh, -> _nbbo_v2.parquet. Same cache.
"""
import os, sys, json, threading, time, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'
V2 = '--v2' in sys.argv[1:]
OUT = R + ('earnings_implied_move_1545_nbbo_v2.parquet' if V2 else 'earnings_implied_move_1545_nbbo.parquet'); CACHE = R + '_cache_earn_im1545_nbbo.jsonl'
KEY = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.split('=', 1)[0] in ('MASSIVE_API_KEY', 'POLYGON_API_KEY')][0]
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY
LOCK = threading.Lock()


def subset():
    e = pd.read_parquet(R + 'earnings_implied_move_1545.parquet')
    l = pd.read_parquet(R + 'earnings_implied_move_1545_legs.parquet', columns=['eid', 'day_n', 'bar1545_stale'])
    ok = l[l.day_n == 1].groupby('eid').bar1545_stale.apply(lambda s: (s == False).sum() == 2)
    e = e[e.implied_move_pct.notna() & (e.stale_call == False) & (e.stale_put == False) & (e.stale_spot == False)
          & (e.k_dist_pct.abs() <= 0.05) & (e.dte <= 30) & (V2 | e.eid.isin(ok[ok].index)) & (pd.to_datetime(e.quote_date) >= '2022-03-01')]
    e = e.assign(exit_fresh=e.eid.isin(ok[ok].index))
    return pd.concat([e.assign(leg=lg, opt_ticker=e[lg + '_ticker'], day_n=dn, date=pd.to_datetime(e[dc]))
                      for lg in ('call', 'put') for dn, dc in ((0, 'quote_date'), (1, 'reaction_date'))], ignore_index=True)[
        ['eid', 'leg', 'opt_ticker', 'day_n', 'date'] + (['exit_fresh'] if V2 else [])]


def fetch(tk, d):
    lo = pd.Timestamp(f'{d:%Y-%m-%d} 04:00', tz='America/New_York').value
    hi = pd.Timestamp(f'{d:%Y-%m-%d} 15:45', tz='America/New_York').value
    p = {'timestamp.gte': lo, 'timestamp.lte': hi, 'order': 'desc', 'sort': 'timestamp', 'limit': 1}
    for a in range(6):
        try:
            r = S.get(f'https://api.massive.com/v3/quotes/{tk}', params=p, timeout=30)
            if r.status_code == 429 or r.status_code >= 500: time.sleep(2 ** a); continue
            res = (r.json().get('results') or [None])[0] if r.ok else None
            return {'opt_ticker': tk, 'date': f'{d:%Y-%m-%d}', 'http': r.status_code, 'q': res}
        except requests.RequestException: time.sleep(2 ** a)
    return None


def main():
    w = int(([a.split('=')[1] for a in sys.argv[1:] if a.startswith('--workers=')] or [6])[0])
    legs = subset()
    done = set()
    if os.path.exists(CACHE):
        for ln in open(CACHE): j = json.loads(ln); done.add((j['opt_ticker'], j['date']))
    todo = sorted({(t, d) for t, d in zip(legs.opt_ticker, legs.date) if (t, f'{d:%Y-%m-%d}') not in done})
    print('legs', len(legs), 'eids', legs.eid.nunique(), 'todo', len(todo), flush=True)
    fails = 0
    with open(CACHE, 'a') as f, ThreadPoolExecutor(w) as ex:
        for i, j in enumerate(ex.map(lambda x: fetch(*x), todo)):
            if j is None: fails += 1; continue
            with LOCK: f.write(json.dumps(j) + '\n')
            if i % 2000 == 0: f.flush(); print(i, flush=True)
    c = pd.DataFrame([json.loads(ln) for ln in open(CACHE)]).drop_duplicates(['opt_ticker', 'date'], keep='last')
    q = pd.json_normalize(c.q.where(c.q.notna(), None).map(lambda x: x or {}))
    c = pd.concat([c[['opt_ticker', 'date', 'http']].reset_index(drop=True), q], axis=1)
    c['date'] = pd.to_datetime(c.date)
    c = c.rename(columns={'bid_price': 'bid', 'ask_price': 'ask', 'sip_timestamp': 'quote_ts'})
    for k in ('bid', 'ask', 'bid_size', 'ask_size', 'quote_ts', 'bid_exchange', 'ask_exchange'):
        if k not in c: c[k] = pd.NA
    c['quote_ts'] = pd.to_datetime(c.quote_ts, utc=True)
    d = legs.merge(c[['opt_ticker', 'date', 'http', 'bid', 'ask', 'bid_size', 'ask_size', 'quote_ts', 'bid_exchange', 'ask_exchange']],
                   on=['opt_ticker', 'date'], how='left')
    d['mid'] = (d.bid + d.ask) / 2; d['spread'] = d.ask - d.bid
    d['available_at'] = d.date.dt.tz_localize('America/New_York') + pd.Timedelta(hours=15, minutes=46)
    d = d.sort_values(['eid', 'leg', 'day_n'])
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('history', len(d), 'eids', d.eid.nunique(), 'quoted', round(d.bid.notna().mean(), 3), 'fails', fails,
          'http', d.http.value_counts(dropna=False).to_dict(), flush=True)


main()
