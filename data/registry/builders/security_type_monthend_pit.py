#!/usr/bin/env python3
"""security_type_monthend_pit_v1: point-in-time security type per ticker at each vendor month-end snapshot (plan:P20; navigator-8 19259720/617ed74f, quantum-navigator 90d96b03).

Rows, key (snap, ticker):
  every ticker_snapshots_monthend row: type as the vendor gave it (NULL for many tickers before 2017-06), available_basis modelled_snap+1d | fetched;
  CS names with a bar in the snap month but absent from the snap, filled from the nearest EARLIER snap (monthend_fill.py), basis 'filled_earlier_snap';
  every other ticker with a bar in the snap month but no snap row: type NULL (no source states one; a literal 'unknown' read as a vendor value, quantum-library 2d59f3cd 12-10), basis 'bar_no_snap' (never silently dropped).
primary_exchange (MIC, 2026-12-23, thread-quantum-library-12): the exchange in the same vendor row as the type (snap row, or the earlier snap a filled row came from; the 303
prior-day listing rows of 2010-03-31 take the nearest earlier month-end); NULL where the vendor gives none and on bar_no_snap rows.
listing_exchange (2026-12-27, quantum-data 7c773a09): the vendor's exchange id whose `mic` equals primary_exchange, from /v3/reference/exchanges
(asset_class stocks) read through the store; matched on mic only, never operating_mic; NULL where primary_exchange is NULL or matches no mic (XCBO).
ADD_COLUMN=1 OUT=<path>: keep every row and column of the installed file as it is and only add listing_exchange (no rebuild from inputs).
Each row is visible from its own snap (snap+1d 00:00 ET modelled, or the fetched time), never back-dated into the month.
Also writes data/registry/gens/stage-tsm/monthend_fill_report.tsv (filled + unfilled counts by year, unfilled CS-without-earlier-snap list).
"""
import json, os, sys, time, urllib.request, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from monthend_fill import R, SNAP, SUPP, load_snaps, fill
O = os.environ.get('OUT') or R + '/data/refdata/security_type_monthend_pit_v1.parquet'   # OUT: a staging path, published on sign


def exchange(src, ticker):
    """primary_exchange of the vendor row (src snap, ticker). A prior-day listing row (snap 2010-03-31) was stored without its exchange: the nearest
    EARLIER month-end's exchange for that ticker, at most 2 months back, never a later one."""
    x = pd.read_parquet(SNAP, columns=['snap', 'ticker', 'primary_exchange']); x['snap'] = pd.to_datetime(x.snap)
    x = x[x.primary_exchange.notna() & (x.primary_exchange != '')]
    k = pd.DataFrame({'snap': pd.to_datetime(pd.Series(list(src))), 'ticker': list(ticker)})
    v = k.merge(x, on=['snap', 'ticker'], how='left').primary_exchange
    u = pd.read_parquet(SUPP, columns=['snap', 'ticker']); u['snap'] = pd.to_datetime(u.snap)
    m = v.isna() & k.set_index(['snap', 'ticker']).index.isin(u.set_index(['snap', 'ticker']).index)
    if m.any():
        q = k[m].reset_index().sort_values('snap')
        y = pd.merge_asof(q, x.sort_values('snap'), on='snap', by='ticker', allow_exact_matches=False, tolerance=pd.Timedelta(days=62))
        v.loc[y['index'].values] = y.primary_exchange.values
    return v.astype(object).where(v.notna(), None).values


def exchange_ids():
    """{mic: id} of the vendor's US stock exchanges, from the store's vendor door. Fails rather than write a half-mapped column."""
    import pyarrow as pa
    body = {'source': 'massive', 'path': '/v3/reference/exchanges', 'params': {'asset_class': 'stocks'}}
    for n in range(5):
        try:
            q = json.dumps({**body, 'as_of_ns': time.time_ns()}).encode()
            r = urllib.request.urlopen(urllib.request.Request(os.environ.get('QF_STORE_URL', 'http://192.168.1.42:30791') + '/req', data=q, headers={'content-type': 'application/json'}), timeout=60)
            m = json.loads(r.headers.get('X-QF-Meta') or '{}'); assert not m.get('refused') and not m.get('more'), m
            t = pa.ipc.open_stream(r.read()).read_all().to_pandas(); break
        except Exception:
            if n == 4: raise
            time.sleep(30)
    t = t[(t.asset_class == 'stocks') & t.mic.notna()]
    assert t.mic.is_unique and {'XNYS', 'XNAS', 'ARCX', 'XASE', 'BATS'} <= set(t.mic), t.mic.tolist()
    return dict(zip(t.mic, t.id.astype(int)))


def add_listing_exchange(o):
    o['listing_exchange'] = o.primary_exchange.map(exchange_ids()).astype('Int64')
    print(o.groupby(['primary_exchange', 'listing_exchange'], dropna=False).size().to_string()); print('listing_exchange null', int(o.listing_exchange.isna().sum()))
    return o


if os.environ.get('ADD_COLUMN') == '1':
    assert os.environ.get('OUT'), 'ADD_COLUMN needs OUT, a staging path'
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(R + '/data/refdata/security_type_monthend_pit_v1.parquet'); assert 'listing_exchange' not in t.column_names
    x = add_listing_exchange(t.select(['primary_exchange']).to_pandas()).listing_exchange
    pq.write_table(t.append_column('listing_exchange', pa.array(x, type=pa.int64())), O + '.part'); os.replace(O + '.part', O); sys.exit(0)

d = load_snaps()
f, rest = fill(d)
rest = rest.assign(type=None, cik=None, cik_basis=None, active_flag=None, available_basis='bar_no_snap')
d['primary_exchange'] = exchange(d.snap, d.ticker)
f['primary_exchange'] = exchange(f.from_snap, f.ticker)
rest['primary_exchange'] = None
cols = ['snap', 'ticker', 'type', 'cik', 'cik_basis', 'active_flag', 'available_at', 'available_basis', 'primary_exchange']
o = pd.concat([d[cols], f[cols], rest[cols]], ignore_index=True).rename(columns={'active_flag': 'active'})
o['active'] = o.active.astype('boolean')
o['snap'] = o.snap.dt.date
o = o.sort_values(['snap', 'ticker']).reset_index(drop=True)
assert not o.duplicated(['snap', 'ticker']).any()
o = add_listing_exchange(o)
o.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('security_type_monthend_pit_v1 rows', len(o), 'snaps', o.snap.nunique(), o.available_basis.value_counts().to_dict())
