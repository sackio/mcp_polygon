"""Lookahead tests for ref_pit (splits, dividends, financials, short interest, congress trades, listing notices on the replay door). Per path: a row or revision known after t is
hidden at t, and a control shows it once t has passed. Run: python3 rest_proxy/tests/test_ref_pit.py (reads the live files)."""
import datetime as dt, json, os, sys
from types import SimpleNamespace as NS

sys.path.insert(0, os.environ.get('REF_PIT_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import ref_pit as P  # noqa: E402


def ns(iso):
    return int(dt.datetime.fromisoformat(iso.replace('Z', '+00:00')).timestamp()) * 10 ** 9


def get(path, t, q):
    st, body, hdr = P.serve(NS(path=path, clock_ns=ns(t), run='test'), q)
    return st, body.get('results', body), hdr


checks = []
# splits: NVDA 10:1, ex 2024-06-10, available_utc 2024-06-10T08:00Z (minute rule: visible from 08:01Z)
S = '/v3/reference/splits'
has = lambda res, d: any(o.get('execution_date') == d for o in res)
checks += [('splits: NVDA 2024-06-10 hidden at 08:00:30Z', not has(get(S, '2024-06-10T08:00:30Z', 'ticker=NVDA&limit=100')[1], '2024-06-10')),
           ('splits: control, shown at 08:01Z', has(get(S, '2024-06-10T08:01:00Z', 'ticker=NVDA&limit=100')[1], '2024-06-10')),
           ('splits: earlier 2021-07-20 split shown at both', has(get(S, '2024-06-10T08:00:30Z', 'ticker=NVDA&limit=100')[1], '2021-07-20'))]

# dividends: APPXX key E006cdf8..., v1 0.002618532 knowable 2026-11-30 05:00Z (00:00 ET -> visible 12-01 00:00 ET),
# v2 0.002707305 knowable 2026-12-03 12:40Z (-> visible 12-04 00:00 ET = 05:00Z)
D, K = '/v3/reference/dividends', 'E006cdf8183766d44c067d981d7f0fcec3aa904a74d4aa21d074df36d2df14533'
amt = lambda t: [o['cash_amount'] for o in get(D, t, 'ticker=APPXX&limit=1000')[1] if o.get('id') == K]
checks += [('dividends: before first version visible -> absent', amt('2026-12-01T04:59:00Z') == []),
           ('dividends: v1 amount at 12-02', amt('2026-12-02T12:00:00Z') == [0.002618532]),
           ('dividends: revision hidden at 12-04 04:59Z', amt('2026-12-04T04:59:00Z') == [0.002618532]),
           ('dividends: control, revision shown at 12-04 05:00Z', amt('2026-12-04T05:00:00Z') == [0.002707305])]

# financials: ADPT 10-K period 2014-12-31: v1 revenue_q 70,076,000 at 2015-02-28 12:45Z, v2 54,482,000 at 2015-03-21 11:45Z
F = '/vX/reference/financials'
rev = lambda t: [o['fields'].get('revenue_q') for o in get(F, t, 'ticker=ADPT&limit=100')[1] if o['end_date'] == '2014-12-31' and o['form'] == '10-K']
checks += [('financials: before filing visible -> absent', rev('2015-02-28T12:45:30Z') == []),
           ('financials: v1 at 2015-03-01', rev('2015-03-01T00:00:00Z') == [70076000.0]),
           ('financials: later filing hidden at 2015-03-21 11:45:30Z', rev('2015-03-21T11:45:30Z') == [70076000.0]),
           ('financials: control, later filing shown at 11:46Z', rev('2015-03-21T11:46:00Z') == [54482000.0]),
           ('financials: ticker required', get(F, '2015-03-01T00:00:00Z', '')[0] == 400),
           ('financials: X-QF-Shape header', 'X-QF-Shape' in get(F, '2015-03-01T00:00:00Z', 'ticker=ADPT')[2]),
           ('paging: next_url when more rows', 'next_url' in P.serve(NS(path=D, clock_ns=ns('2026-12-05T00:00:00Z'), run='t'), 'ticker=AAPL&limit=2')[1])]

# short interest: AAAA settlement 2025-07-31, knowable 2025-08-13 13:30Z (modelled FINRA publication) -> visible 13:31Z
SI = '/stocks/v1/short-interest'
si = lambda t, tk='AAAA': [o['short_interest'] for o in get(SI, t, f'ticker={tk}&limit=1000')[1] if o['settlement_date'] == '2025-07-31']
checks += [('short interest: AAAA 2025-07-31 hidden at 13:30Z', si('2025-08-13T13:30:00Z') == []),
           ('short interest: control, shown at 13:31Z', si('2025-08-13T13:31:00Z') == [8189]),
           ('short interest: ticker required', get(SI, '2025-08-13T13:31:00Z', '')[0] == 400)]
# GME settlement 2020-05-15 was first seen 2026-11 (finra available_at later than the model): hidden at a 2020 clock
gme = lambda t: [o for o in get(SI, t, 'ticker=GME&limit=1000&settlement_date=2020-05-15')[1]]
checks += [('short interest: late-seen GME 2020-05-15 hidden in 2020', gme('2020-06-30T00:00:00Z') == []),
           ('short interest: control, GME 2020-05-15 shown 2026-12-01', len(gme('2026-12-01T00:00:00Z')) == 1)]

# congress: AAPL PTR 20035563 public (congress_ptr_public_v1, measured first-seen) 2026-10-28 13:15:04Z: +60 s -> 13:16:04,
# minute rule -> visible 13:17Z
C = '/qf/v1/congress-trades'
cg = lambda t: [o for o in get(C, t, 'ticker=AAPL&limit=1000&filedDate=2026-10-27')[1] if o['filingId'] == '20035563']
checks += [('congress: AAPL PTR 20035563 hidden one minute before visible', cg('2026-10-28T13:16:00Z') == []),
           ('congress: control, shown at 13:17Z', len(cg('2026-10-28T13:17:00Z')) > 0),
           ('congress: filingStatus never served', all('filingStatus' not in o for o in get(C, '2026-12-01T00:00:00Z', 'limit=1000')[1])),
           ('congress: history served (rows filed before 2015 visible at 2015-01-01)', len(get(C, '2015-01-01T00:00:00Z', 'limit=5')[1]) > 0),
           ('congress: X-QF-Shape header', 'X-QF-Shape' in get(C, '2026-12-01T00:00:00Z', 'ticker=AAPL')[2])]

# security types: SPY snap 2026-11-30 (fetched) in the security_type_monthend_pit_v1 store, visible_at 2026-12-07 05:38:24Z
# (snapshots store: first capture). Hidden 1 s before, shown at it; a no-ticker read returns one row per ticker.
T = '/qf/v1/security-types'
st = lambda t, q='ticker=SPY': get(T, t, q)[1]
checks += [('security types: SPY 2026-11-30 snap hidden 1 s before visible_at', all(o['snap'] != '2026-11-30' for o in st('2026-12-07T05:38:23Z'))),
           ('security types: control, SPY ETF at snap 2026-11-30 at visible_at', [(o['type'], o['snap']) for o in st('2026-12-07T05:38:24Z')] == [('ETF', '2026-11-30')]),
           ('security types: history needs ticker', get(T, '2026-12-08T00:00:00Z', 'history=true')[0] == 400),
           ('security types: one row per ticker without ticker', (lambda r: len(r) == len({o['ticker'] for o in r}) and len(r) == 1000)(st('2026-12-08T00:00:00Z', 'limit=1000&type=CS'))),
           ('security types: X-QF-Shape header', 'X-QF-Shape' in get(T, '2026-12-08T00:00:00Z', 'ticker=SPY')[2])]

# listing notices: MULN 8-K Item 3.01 acc 0001104659-23-098802, EDGAR acceptance 2023-09-07 12:00:25Z -> store visible 12:01Z;
# the exchange_listing_notices_v2 row for it (filedDate Thu 09-07) at the next XNYS session 16:00 ET = Fri 09-08 20:00Z
L, ACC = '/qf/v1/listing-notices', '0001104659-23-098802'
ln = lambda t: [o['source'] for o in get(L, t, 'ticker=MULN&limit=1000')[1] if o.get('accessionNumber') == ACC]
checks += [('listing: MULN 8-K 3.01 hidden at 12:00Z', ln('2023-09-07T12:00:00Z') == []),
           ('listing: control, 8-K row shown at 12:01Z', ln('2023-09-07T12:01:00Z') == ['sec_filing_events_v2']),
           ('listing: exchange row still hidden at 09-08 19:59Z', ln('2023-09-08T19:59:00Z') == ['sec_filing_events_v2']),
           ('listing: control, exchange row at 16:00 ET 09-08', ln('2023-09-08T20:00:00Z') == ['exchange_listing_notices_v2'])]
# 25-NSE MULN filed Tue 2012-10-02: next XNYS session Wed 10-03 16:00 EDT = 20:00Z
nse = lambda t: [o for o in get(L, t, 'ticker=MULN&limit=1000&eventType=delisting')[1] if o.get('form') == '25-NSE' and o['filedDate'] == '2012-10-02']
checks += [('listing: 25-NSE hidden at 2012-10-03 19:59Z', nse('2012-10-03T19:59:00Z') == []),
           ('listing: control, 25-NSE shown at 20:00Z', len(nse('2012-10-03T20:00:00Z')) >= 1),
           ('listing: Fri filing waits for Mon session (MULN 8-K 2022-09-09 exchange row hidden Sat)',
            [o['source'] for o in get(L, '2022-09-10T20:00:00Z', 'ticker=MULN&limit=1000')[1] if o.get('accessionNumber') == '0001104659-22-098921'] != ['exchange_listing_notices_v2'])]

for name, ok in checks:
    print('PASS' if ok else 'FAIL', name)
print(json.dumps({'passed': sum(ok for _, ok in checks), 'total': len(checks)}))
sys.exit(0 if all(ok for _, ok in checks) else 1)
