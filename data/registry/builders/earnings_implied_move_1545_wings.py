"""earnings_implied_move_1545_wings: iron-fly wings for the eids of earnings_implied_move_1545_nbbo (thread-tradedesk-111).
Same expiry as the parent straddle. mult m in (1.0, 1.5, 2.0; 2.0 added 11-21 for thread-quantum-lab-9 E1-IFLY2X): call wing = nearest listed strike >= strike*(1+m*implied_move_pct),
put wing = nearest listed strike <= strike*(1-m*implied_move_pct); listed = REST /v3/reference/options/contracts as_of quote_date.
NBBO = REST /v3/quotes last quote at or before 15:45:00 ET on day_n 0 (quote_date) and 1 (reaction_date), same as _nbbo.
Resumable: raw answers cached in refdata/_cache_earn_im1545_wings_{chain,q}.jsonl.
-> refdata/earnings_implied_move_1545_wings.parquet (eid x mult x leg x day_n).  usage: earnings_implied_move_1545_wings.py [--workers=N]
"""
import os, sys, json, time, requests, numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'
V2 = '--v2' in sys.argv[1:]  # thread-tradedesk-111 10-31: eids of _nbbo_v2 (fresh entry only) -> _wings_v2.parquet, same caches
OUT = R + ('earnings_implied_move_1545_wings_v2.parquet' if V2 else 'earnings_implied_move_1545_wings.parquet')
CC, QC = R + '_cache_earn_im1545_wings_chain.jsonl', R + '_cache_earn_im1545_wings_q.jsonl'
KEY = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.split('=', 1)[0] in ('MASSIVE_API_KEY', 'POLYGON_API_KEY')][0]
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + KEY
API = 'https://api.massive.com'


def get(url, p=None):
    for a in range(6):
        try:
            r = S.get(url, params=p, timeout=30)
            if r.status_code == 429 or r.status_code >= 500: time.sleep(2 ** a); continue
            return r
        except requests.RequestException: time.sleep(2 ** a)
    return None


def chain(k):
    tk, exp, asof = k
    res, url, p = [], API + '/v3/reference/options/contracts', {'underlying_ticker': tk, 'expiration_date': exp, 'as_of': asof, 'limit': 1000}
    while url:
        r = get(url, p)
        if r is None or not r.ok: return None
        j = r.json(); res += [(x['contract_type'], x['strike_price'], x['ticker']) for x in j.get('results', [])]
        url, p = j.get('next_url'), None
    return {'k': list(k), 'c': res}


def quote(k):
    tk, d = k
    p = {'timestamp.gte': pd.Timestamp(f'{d} 04:00', tz='America/New_York').value,
         'timestamp.lte': pd.Timestamp(f'{d} 15:45', tz='America/New_York').value, 'order': 'desc', 'sort': 'timestamp', 'limit': 1}
    r = get(f'{API}/v3/quotes/{tk}', p)
    if r is None: return None
    return {'k': list(k), 'http': r.status_code, 'q': (r.json().get('results') or [None])[0] if r.ok else None}


def run(fn, keys, cache, w):
    done = set()
    if os.path.exists(cache):
        for ln in open(cache): done.add(tuple(json.loads(ln)['k']))
    todo = [k for k in keys if k not in done]; fails = 0
    print(os.path.basename(cache), 'todo', len(todo), flush=True)
    with open(cache, 'a') as f, ThreadPoolExecutor(w) as ex:
        for i, j in enumerate(ex.map(fn, todo)):
            if j is None: fails += 1; continue
            f.write(json.dumps(j) + '\n')
            if i % 2000 == 0: f.flush(); print(i, flush=True)
    out = {}
    for ln in open(cache): j = json.loads(ln); out[tuple(j['k'])] = j
    return out, fails


def main():
    w = int(([a.split('=')[1] for a in sys.argv[1:] if a.startswith('--workers=')] or [6])[0])
    eids = pd.read_parquet(R + ('earnings_implied_move_1545_nbbo_v2.parquet' if V2 else 'earnings_implied_move_1545_nbbo.parquet'), columns=['eid']).eid.unique()
    e = pd.read_parquet(R + 'earnings_implied_move_1545.parquet')
    e = e[e.eid.isin(eids)].copy()
    for c in ('quote_date', 'reaction_date', 'expiry'): e[c] = pd.to_datetime(e[c]).dt.strftime('%Y-%m-%d')
    e['root'] = e.call_ticker.str[2:-15]
    ch, f1 = run(chain, sorted(set(zip(e.root, e.expiry, e.quote_date))), CC, w)
    rows = []
    for r in e.itertuples():
        c = (ch.get((r.root, r.expiry, r.quote_date)) or {}).get('c') or []
        calls = sorted((s, t) for ty, s, t in c if ty == 'call'); puts = sorted((s, t) for ty, s, t in c if ty == 'put')
        for m in (1.0, 1.5, 2.0):
            hi, lo = r.strike * (1 + m * r.implied_move_pct), r.strike * (1 - m * r.implied_move_pct)
            cw = next(((s, t) for s, t in calls if s >= hi - 1e-9), (np.nan, None))
            pw = next(((s, t) for s, t in reversed(puts) if s <= lo + 1e-9), (np.nan, None))
            for leg, (s, t) in (('call', cw), ('put', pw)):
                for dn, d in ((0, r.quote_date), (1, r.reaction_date)):
                    rows.append((r.eid, m, leg, dn, d, r.strike, hi if leg == 'call' else lo, s, t, len(c)))
    L = pd.DataFrame(rows, columns=['eid', 'mult', 'leg', 'day_n', 'date', 'atm_strike', 'target_strike', 'wing_strike', 'opt_ticker', 'n_listed'])
    q, f2 = run(quote, sorted({(t, d) for t, d in zip(L.opt_ticker, L.date) if t}), QC, w)
    Q = pd.DataFrame([{'opt_ticker': k[0], 'date': k[1], 'http': v['http'], **(v['q'] or {})} for k, v in q.items()])
    Q = Q.rename(columns={'bid_price': 'bid', 'ask_price': 'ask', 'sip_timestamp': 'quote_ts'})
    for k in ('bid', 'ask', 'bid_size', 'ask_size', 'quote_ts', 'bid_exchange', 'ask_exchange'):
        if k not in Q: Q[k] = np.nan
    d = L.merge(Q[['opt_ticker', 'date', 'http', 'bid', 'ask', 'bid_size', 'ask_size', 'quote_ts', 'bid_exchange', 'ask_exchange']],
                on=['opt_ticker', 'date'], how='left')
    d['date'] = pd.to_datetime(d.date); d['quote_ts'] = pd.to_datetime(d.quote_ts, utc=True)
    d['mid'] = (d.bid + d.ask) / 2; d['spread'] = d.ask - d.bid
    d['available_at'] = d.date.dt.tz_localize('America/New_York') + pd.Timedelta(hours=15, minutes=46)
    d = d.sort_values(['eid', 'mult', 'leg', 'day_n'])
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('history', len(d), 'eids', d.eid.nunique(), 'wing found', round(d.opt_ticker.notna().mean(), 3),
          'quoted', round(d.bid.notna().mean(), 3), 'fails', f1 + f2, flush=True)


main()
