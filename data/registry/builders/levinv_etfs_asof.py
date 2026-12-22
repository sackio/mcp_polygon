#!/usr/bin/env python3
"""levinv_etfs_asof: leveraged / inverse ETF-ETN-ETV membership AS OF each date, from that date's reference query only
(quantum-navigator 54573280 + quantum-reviewer 4f3d5376/14503221/3fa8abd9, 11-28; replaces levinv_etfs_hist, which took
membership from today's reference list = survivorship).
  membership(D) = /v3/reference/tickers?date=D&type=T&active={true,false} for T in ETF, ETN, ETV (delisted included),
                  every page; a member is a row the D query returns active (products delisted LATER come back active on
                  D: TVIX 2019-06-28, XIV 2017-06-30, measured), name-regex (levinv_class.hit) on the name the query
                  returns for D. Types as levinv_etfs_pit (ETF/ETN/ETV; 'SP' products such as UGAZ are not). Nothing else: no seed
                  list, no trade-span inference, no today's-name lookups.
Calls go through rest_proxy 24402 (holds the key; no credential here). Usage:
  levinv_etfs_asof.py --dates 2026-11-17,2026-11-20 --out X.parquet      # explicit dates
  levinv_etfs_asof.py --month-ends 2004-01 2025-10 --out X.parquet       # last weekday of each month
  levinv_etfs_asof.py --coverage 2004 2025                               # per-year count of all ETF/ETN/ETV rows (Jun 30)
Coverage (measured 11-28, Jun 30 counts): the dated endpoint is sparse before 2016-10-31 (2016-09-30: 298 ETF/ETN/ETV
rows, 7 matches; 2016-10-31: 1,949 / 241). Build from 2016-10. Delisting day counts as membership (see main loop; reviewer p8r). Live match: active rows == levinv_etfs_pit live rows on
2026-11-20 (788) and 11-25 (800); 11-17 misses ASTN, RKLZ (790 live).
Out: date, ticker, name, type, active, class, is_etf, source='reference_asof'."""
import argparse, json, os, sys, time, urllib.parse, urllib.request
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from levinv_class import hit, klass
P = os.environ.get('REST_PROXY', 'http://192.168.1.168:24402')
TYPES = ('ETF', 'ETN', 'ETV', 'ETS')   # ETS: the dated endpoint's label for single-stock funds (AAPU 2024-06-28 = ETS, today = ETF; measured 11-28)


def get(u):
    for i in range(6):
        try: return json.load(urllib.request.urlopen(u, timeout=120))
        except Exception:
            if i == 5: raise
            time.sleep(2 ** i)


def pages(q):
    u = P + '/v3/reference/tickers?' + urllib.parse.urlencode({**q, 'market': 'stocks', 'limit': 1000})
    while u:
        j = get(u); yield from j.get('results') or []
        n = j.get('next_url')
        u = (P + '/' + n.split('/', 3)[3]) if n else None


def asof(d):
    rows = []
    for t in TYPES:
        for a in ('true', 'false'):
            for r in pages({'date': d, 'type': t, 'active': a}):
                rows.append({'date': d, 'ticker': r.get('ticker'), 'name': r.get('name'), 'type': r.get('type') or t, 'active': a == 'true',
                             'delisted_on_d': a == 'false' and (r.get('delisted_utc') or '')[:10] == d})
    return pd.DataFrame(rows, columns=['date', 'ticker', 'name', 'type', 'active', 'delisted_on_d'])


def month_ends(a, b):
    return [str(x.date()) for x in pd.date_range(a + '-01', pd.Timestamp(b + '-01') + pd.offsets.MonthEnd(0), freq='BME')]


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--dates'); ap.add_argument('--month-ends', nargs=2); ap.add_argument('--coverage', nargs=2, type=int)
    ap.add_argument('--append-prev-month', action='store_true', help='append the previous month-end to --out in place '
                    '(watchdog APPEND_PINS rule, quantum-reviewer f28cde71 @a3f4658); a no-op when that date is already in it')
    ap.add_argument('--out'); a = ap.parse_args()
    base = None
    if a.append_prev_month:
        now = pd.Timestamp.now(tz='America/New_York')
        d = (now.normalize().tz_localize(None) - pd.offsets.MonthBegin(1)) + pd.offsets.BMonthEnd(0)   # last weekday of last month
        if d >= now.normalize().tz_localize(None).replace(day=1): d -= pd.offsets.BMonthEnd(1)
        base = pd.read_parquet(a.out)
        if (base['date'] >= d).any():
            print('nothing to append: %s already present (max %s)' % (d.date(), base['date'].max().date())); sys.exit(0)
        a.dates = d.strftime('%Y-%m-%d')
    if a.coverage:
        for y in range(a.coverage[0], a.coverage[1] + 1):
            d = asof(f'{y}-06-30'); m = d[d.name.fillna('').map(hit)]
            print(y, 'all', len(d), 'delisted', int((~d.active).sum()), 'levinv', len(m), flush=True)
        sys.exit(0)
    ds = a.dates.split(',') if a.dates else month_ends(*a.month_ends)
    out = []
    for i, d in enumerate(ds):
        x = asof(d); x = x[(x.active | x.delisted_on_d) & x.name.fillna('').map(hit)].drop_duplicates(['date', 'ticker']).drop(columns='delisted_on_d')
        # member on D = active on D, or delisted_utc == D. The vendor stamps delisted_utc at 00:00Z of the first day without
        # trading and publishes it a day later (ASTN/RKLZ: delisted_utc 2026-11-17T00:00Z, record updated 11-18 07:09Z, last bar
        # 11-16), so a live observer on D still lists it. Counting D-delistings keeps the as-of side on the late side of live.
        out.append(x); print(d, len(x), flush=True)
    o = pd.concat(out, ignore_index=True)
    o['date'] = pd.to_datetime(o['date']); o['class'] = o.name.map(klass)
    o['is_etf'] = o.type.map({'ETF': True, 'ETV': True, 'ETS': True, 'ETN': False}).astype('boolean'); o['source'] = 'reference_asof'
    if base is not None:
        assert list(o.columns) == list(base.columns), (list(o.columns), list(base.columns))
        o = pd.concat([base, o.astype(base.dtypes.to_dict())], ignore_index=True)
        assert not o.duplicated(['date', 'ticker']).any()
    o.to_parquet(a.out + '.part', index=False); os.replace(a.out + '.part', a.out); print('wrote', a.out, len(o))
