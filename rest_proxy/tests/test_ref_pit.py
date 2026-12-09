"""Lookahead tests for ref_pit (splits, dividends, financials, short interest, congress trades on the replay door). Per path: a row or revision known after t is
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

# congress: AAPL PTR 20035563 lot h=0e27fc3d5156c3a7, first captured visible_at 2026-11-16T09:37:01Z
C = '/qf/v1/congress-trades'
cg = lambda t: [o['id'] for o in get(C, t, 'ticker=AAPL&limit=1000')[1] if o['id'] == '0e27fc3d5156c3a7']
checks += [('congress: AAPL lot hidden one minute before capture', cg('2026-11-16T09:36:01Z') == []),
           ('congress: control, shown at capture visible_at', cg('2026-11-16T09:37:01Z') == ['0e27fc3d5156c3a7']),
           ('congress: one row per lot after later re-captures', cg('2026-12-01T00:00:00Z') == ['0e27fc3d5156c3a7']),
           ('congress: X-QF-Shape header', 'X-QF-Shape' in get(C, '2026-12-01T00:00:00Z', 'ticker=AAPL')[2])]

for name, ok in checks:
    print('PASS' if ok else 'FAIL', name)
print(json.dumps({'passed': sum(ok for _, ok in checks), 'total': len(checks)}))
sys.exit(0 if all(ok for _, ok in checks) else 1)
