"""Shared loader for registry datasets (massive seat, 2026-10-30; tradedesk centralization sweep 10-29).

    import sys; sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/data/registry')
    from load import load, minute_bars, path
    df = load('sec_form4_acceptance_v1', cols=['accession', 'acceptance_datetime'],
              filters=[('filing_date', '>=', '2020-01-01')], asof='2024-06-30 16:00')
    bars = minute_bars('2026-10-29', ['AAPL', 'MSFT'], cols=['ticker', 'window_start', 'close'])

load(): path from catalog.json (meta + external, rebuilt by build_catalog.py); when the entry is node_cache and the
node-local copy exists (<CACHE_ROOT>/<absolute NAS path>) that copy is read instead. asof keeps rows with
avail_col <= asof (the entry's avail_col, else time_col); a dataset with neither raises rather than silently skipping
PIT. filters are pyarrow-style tuples. minute_bars(): one day of the ts-sorted minute_aggs_v1 corpus, ticker 'in'
filter + column projection; window_start is epoch NANOSECONDS UTC, rows sorted by window_start, not by ticker."""
import json, os
import pandas as pd

REG = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.dirname(REG)
CACHE_ROOT = os.environ.get('TRADEDESK_CACHE_ROOT', '/var/lib/tradedesk-cache')
MINUTE_ROOT = '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/minute_aggs_v1'
_CAT = {}


def entry(name):
    p = os.path.join(REG, 'catalog.json'); m = os.path.getmtime(p)
    if _CAT.get('m') != m:
        _CAT.update(m=m, d={e['name']: e for e in json.load(open(p))['datasets']})
    if name not in _CAT['d']:
        raise KeyError(f'{name} not in catalog.json; search with find.py')
    return _CAT['d'][name]


def path(name):
    """Readable path for a dataset: the node-local cache copy if present, else the NAS path."""
    e = entry(name); p = e.get('path') or ''
    if p and not os.path.isabs(p): p = os.path.join(DATA, p)
    if e.get('node_cache') and p:
        c = CACHE_ROOT + p
        if os.path.exists(c): return c
    return p


def load(name, cols=None, filters=None, asof=None):
    e = entry(name); p = path(name)
    if not p.endswith('.parquet'):
        raise ValueError(f'{name}: not a parquet ({p or e.get("source")}); read it directly')
    filters = list(filters or [])
    if asof is not None:
        ac = e.get('avail_col') or e.get('time_col')
        if not ac: raise ValueError(f'{name}: no avail_col/time_col in the registry, asof cannot be applied')
        t = pd.Timestamp(asof)
        if cols is not None and ac not in cols: cols = list(cols) + [ac]
        d = pd.read_parquet(p, columns=cols, filters=filters or None)
        if pd.api.types.is_datetime64_any_dtype(d[ac]): s = d[ac]
        elif pd.api.types.is_integer_dtype(d[ac]):  # epoch ints: unit from the registry (avail_unit), never guessed as ns
            if not e.get('avail_unit'): raise ValueError(f'{name}: integer avail_col {ac} with no avail_unit in the registry')
            s = pd.to_datetime(d[ac], unit=e['avail_unit'], utc=True)
        else: s = pd.to_datetime(d[ac], errors='coerce')
        if s.dt.tz is not None and t.tz is None: t = t.tz_localize('America/New_York')
        elif s.dt.tz is None and t.tz is not None: t = t.tz_convert('America/New_York').tz_localize(None)
        return d[s <= t].reset_index(drop=True)
    return pd.read_parquet(p, columns=cols, filters=filters or None)


def total_return(ticker, start=None):
    """Daily close-to-close TOTAL return for one ticker from stock_day_aggs_adj (split-adjusted c_adj) + dividends_all
    (cash on ex-date, rescaled by c_adj/c so it is in adjusted units). Index date (ex-date return includes the cash).
    Replaces the desk-local spy_tr() copies (macro score_g2, sniff recost_g2, finance). Starts 2003-09-10 for SPY;
    for SPY before that use spy_total_return_v1."""
    d = load('stock_day_aggs_adj', cols=['date', 'c', 'c_adj'], filters=[('ticker', '=', ticker)]).drop_duplicates('date', keep='last')
    d['date'] = pd.to_datetime(d['date']).dt.tz_localize(None).dt.normalize()  # 'date' is a STRING column: slice after load
    if start: d = d[d.date >= pd.Timestamp(start) - pd.Timedelta(days=7)]  # a week of lead so the first return has its prior close
    v = load('dividends_all', cols=['ex_dividend_date', 'cash_amount'], filters=[('ticker', '=', ticker)])
    v = v.assign(date=pd.to_datetime(v.ex_dividend_date)).groupby('date').cash_amount.sum()
    d = d.set_index('date').sort_index(); d['div'] = v.reindex(d.index).fillna(0.0)
    r = ((d.c_adj + d['div'] * d.c_adj / d.c) / d.c_adj.shift() - 1).dropna().rename(ticker)
    return r[r.index >= pd.Timestamp(start)] if start else r


def minute_bars(day, tickers=None, cols=None):
    """day 'YYYY-MM-DD'; tickers list or None (whole market, ~1.9M rows); cols subset of
    ticker, volume, open, close, high, low, window_start (ns UTC), transactions."""
    y, m, d = day.split('-'); p = f'{MINUTE_ROOT}/{y}/{m}/{d}.parquet'
    if not os.path.exists(p): raise FileNotFoundError(p)
    return pd.read_parquet(p, columns=cols, filters=[('ticker', 'in', list(tickers))] if tickers else None)
