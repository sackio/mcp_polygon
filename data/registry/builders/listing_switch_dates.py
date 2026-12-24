#!/usr/bin/env python3
"""Day a ticker's primary_exchange switches, from the vendor's dated listing /v3/reference/tickers/{t}?date=D (quantum-data 9bf0f03e,
official close v3). IN: csv ticker, month, listing_before, listing_after, reason. The window of a row is the last trading day before the
month (or before the gap start named in `reason`) to the last trading day of the month. A day the ticker is not active
is answered by its inactive row in the dated list (used_inactive). Both ends are asked, then a binary search over
the trading days between them. available_at = our fetch time (the vendor gives no time for the change).
OUT.parquet, one row per input row:
  status       switch | no_change (both ends give one exchange) | not_dated (an end has no dated answer) | gap_inside (no answer on up to 13 days
               spread over the days between last_day_before and first_day_after, which are then not adjacent) | third_exchange (a probed day gives neither end's exchange; first/last day columns null)
  dated_answer both ends answered; agrees = the ends equal listing_before and listing_after
  last_day_before / first_day_after   trading days around the switch, adjacent when status = switch; exchange_before / exchange_after = the vendor's MICs
OUT.probes.parquet: every request (ticker, month, date, http status, exchange, composite_figi, list_date, fetched_at), figi changes = two issuers.
"""
import os, re, sys, time, threading, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor
IN, OUT, DAYS = sys.argv[1:4]; LIM = int(os.environ.get('LIM', '0'))
REPO = '/mnt/nas/data/code/forks/mcp_polygon'
K = [l.split('=', 1)[1].strip().strip('"\'') for l in open(REPO + '/.env') if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]
S = threading.local(); P = []; PL = threading.Lock()
days = [l.strip() for l in open(DAYS) if l.strip()]


def ask(t, m, d):
    """The vendor's exchange for t on d: the ticker page, else (404 = not active that day) the dated list's inactive row."""
    x = req(t, m, d, f'https://api.massive.com/v3/reference/tickers/{requests.utils.quote(t, safe="")}', {'date': d}, 'active')
    return x if x is not None else req(t, m, d, 'https://api.massive.com/v3/reference/tickers', {'ticker': t, 'date': d, 'active': 'false'}, 'inactive')


def req(t, m, d, url, q, basis):
    s = getattr(S, 's', None) or requests.Session(); S.s = s; e = None
    for k in range(7):
        try:
            r = s.get(url, params=q, headers={'Authorization': 'Bearer ' + K}, timeout=30)
            if r.status_code in (200, 404):
                j = (r.json().get('results') or {}) if r.status_code == 200 else {}
                if isinstance(j, list): j = j[0] if len({k.get('primary_exchange') for k in j}) == 1 else {}   # two issuers on two exchanges: no answer
                with PL: P.append((t, m, d, basis, r.status_code, j.get('primary_exchange'), j.get('composite_figi'), j.get('list_date'), pd.Timestamp.now(tz='UTC')))
                return j.get('primary_exchange')
            e = r.status_code
        except requests.RequestException as x:
            e = type(x).__name__
        time.sleep(min(2 ** k, 30))
    raise RuntimeError(f'{t} {d}: {e}')   # never recorded as "no answer"


def one(r):
    g = re.search(r'gap_from_(\d{4}-\d{2})', r.reason); a = (g[1] if g else r.month) + '-01'
    w = [d for d in days if d >= a and d[:7] <= r.month]; w = [d for d in days if d < a][-1:] + w
    lo, hi = 0, len(w) - 1; x, y = ask(r.ticker, r.month, w[lo]), ask(r.ticker, r.month, w[hi]); st = None
    if x is None or y is None: st = 'not_dated'
    elif x == y: st = 'no_change'
    while st is None and hi - lo > 1:
        i = (lo + hi) // 2; z = ask(r.ticker, r.month, w[i])
        if z is None:   # a gap: try up to 12 other days spread over (lo, hi); none answered -> the switch is somewhere in the gap
            for i in sorted({lo + 1 + k * (hi - lo - 2) // 11 for k in range(12)} - {i}, key=lambda q: abs(q - (lo + hi) / 2)):
                z = ask(r.ticker, r.month, w[i])
                if z is not None: break
        if z == x: lo = i
        elif z == y: hi = i
        else: st = 'gap_inside' if z is None else 'third_exchange'
    ok = st in (None, 'gap_inside')
    return dict(ticker=r.ticker, month=r.month, listing_before=r.listing_before, listing_after=r.listing_after, reason=r.reason, window_from=w[0], window_to=w[-1],
                exchange_before=x, exchange_after=y, status=st or 'switch', dated_answer=x is not None and y is not None,
                agrees=x == r.listing_before and y == r.listing_after, last_day_before=w[lo] if ok else None, first_day_after=w[hi] if ok else None,
                available_at=pd.Timestamp.now(tz='UTC'))


d = pd.read_csv(IN, dtype=str, keep_default_na=False).replace({'listing_after': {'': None}, 'listing_before': {'': None}})
if LIM: d = d.sample(LIM, random_state=1)
with ThreadPoolExecutor(12) as ex: o = pd.DataFrame(list(ex.map(one, d.itertuples(index=False))))
p = pd.DataFrame(P, columns=['ticker', 'month', 'date', 'basis', 'http', 'primary_exchange', 'composite_figi', 'list_date', 'fetched_at'])
ina = set(p[(p.basis == 'inactive') & p.primary_exchange.notna()][['ticker', 'month']].itertuples(index=False, name=None))
o['used_inactive'] = [(a, b) in ina for a, b in zip(o.ticker, o.month)]
f = p[p.composite_figi.notna()].groupby(['ticker', 'month']).composite_figi.nunique(); o['figi_changes'] = [f.get((a, b), 0) > 1 for a, b in zip(o.ticker, o.month)]
assert len(o) == len(d)
for x, n in ((o, OUT), (p, OUT.replace('.parquet', '.probes.parquet'))): x.to_parquet(n + '.part', index=False); os.replace(n + '.part', n)
print('rows', len(o), 'requests', len(p), o.status.value_counts().to_dict(), 'agrees', int(o.agrees.sum()), 'figi_changes', int(o.figi_changes.sum()), flush=True)
