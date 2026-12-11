"""Stock aggregates for the REST replay door (serve_v0 dispatches here). massive/p7q, quantum-navigator 11-27 20:04.

Served, all as of the run's clock (r.clock_ns), adjusted=true by default as the vendor:
  /v2/aggs/ticker/<T>/range/1/day/<from>/<to>      from stock_day_aggs_unadj_pit_v1 (one parquet per year)
  /v2/aggs/ticker/<T>/prev                         the last session before the clock's ET date, visible at the clock
  /v2/aggs/grouped/locale/us/market/stocks/<D>     every ticker's bar for D visible at the clock
  /v2/aggs/ticker/<T>/range/1/minute/<from>/<to>   vendor final minute bars (zticker us_stocks_sip/minute_aggs_v1), every session
  /v2/aggs/ticker/<T>/range/<n>/minute|hour/<f>/<t> buckets of n minutes/hours (epoch-aligned, dividing a day) rolled up from those minutes;
                                                   a bucket is visible at its END + 60 s (its last minute's visibility), never forming
                                                   (massive 12-11, quantum-navigator 21:28Z relaying Ben: qe time bars of any interval)
Rules (registry visible.py, applied here without pandas):
  day row visible at floor_min(visible_utc) + 60 s (minute cadence, no period col); latest visible row per (ticker, date).
  unsafe_fields v, transactions: null on rows whose date < 2026-11-14 (reviewer 11-27, col: date). No licence release on this door yet.
  minute bar starting t visible at t + 120 s (bar end + 60 s vendor lag, MODELLED provisional on every date; quantum-reviewer 11-27 20:04, 11-30);
    v,vw,n null on all dates; o/h/l/c served. 
  splits: split_factors_pit_v1 rows visible at floor_min(available_utc) + 60 s; adjusted bar d divides prices (multiplies volume) by
    the product of price_divisor over visible splits with ex_date > d; latest visible row per (ticker, ex_date).
vw is never served (no source column). Named refusals, never today's data."""
import datetime as dt, os, re, urllib.parse
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
DAY = os.environ.get('QF_STOCK_DAY_PIT', '/mnt/nas/data/quantum/refdata/stock_day_aggs_unadj_pit_v1')
SPLITS = os.environ.get('QF_SPLITS_PIT', '/mnt/nas/data/quantum/refdata/split_factors_pit_v1.parquet')
MINUTE = os.environ.get('QF_ZTICKER_MINUTE', '/mnt/nas/data/quantum/zticker/us_stocks_sip/minute_aggs_v1')
UNSAFE_BEFORE = '2026-11-14'
MIN_LAG_NS = 120 * 10 ** 9
M = 60 * 10 ** 9
HDR_DAY = {'X-QF-Lane': 'stock_day_aggs_unadj_pit_v1', 'X-QF-Unsafe-Fields': 'v,n null before 2026-11-14'}
HDR_MIN = {'X-QF-Lane': 'zticker us_stocks_sip/minute_aggs_v1 (vendor final)', 'X-QF-Asof-Stamp': 'bar start + 120 s MODELLED provisional',
           'X-QF-Unsafe-Fields': 'v,vw,n null on all dates'}
RX_RANGE = re.compile(r'/v2/aggs/ticker/([^/]+)/range/(\d+)/(\w+)/([^/]+)/([^/]+)')
RX_PREV = re.compile(r'/v2/aggs/ticker/([^/]+)/prev')
RX_GROUPED = re.compile(r'/v2/aggs/grouped/locale/(\w+)/market/(\w+)/([\d-]+)')


def match(path):
    return bool(RX_RANGE.fullmatch(path) or RX_PREV.fullmatch(path) or RX_GROUPED.fullmatch(path))


def _ref(status, code, msg, hdr=None, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, dict(hdr or HDR_DAY)


def _vis(ns_col, clock):
    import pyarrow.compute as pc
    return pc.less_equal(pc.add(pc.multiply(pc.divide(ns_col, M), M), M), clock)   # integer floor to the minute, + 1 min


def _et_date(ns):
    return dt.datetime.fromtimestamp(ns / 1e9, ET).date()


def _day_ms(d):
    return int(dt.datetime.combine(d, dt.time(), ET).timestamp()) * 1000


def _date_arg(v, end=False):
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v):
        return dt.date.fromisoformat(v)
    if re.fullmatch(r'\d{10,13}', v):
        return _et_date(int(v) * 10 ** (19 - len(v)) if len(v) < 19 else int(v))
    raise ValueError(f'bad date {v!r}: YYYY-MM-DD or ms')


def _splits(clock, tickers=None):
    """{ticker: [(ex_date, divisor)]} visible at clock, latest visible row per (ticker, ex_date)."""
    import pyarrow.parquet as pq, pyarrow.compute as pc
    sup = 'superseded_utc' in pq.read_schema(SPLITS).names   # append-only file (quantum-data 2bd09e749): in force while avail <= clock < superseded
    t = pq.read_table(SPLITS, columns=['ticker', 'ex_date', 'price_divisor', 'available_utc'] + (['superseded_utc'] if sup else []),
                      filters=[('ticker', 'in', list(tickers))] if tickers else None)
    t = t.filter(_vis(t['available_utc'], clock))
    if sup:
        t = t.filter(pc.or_kleene(pc.is_null(t['superseded_utc']), pc.invert(_vis(t['superseded_utc'], clock))))
    best = {}
    for tk, ex, pd_, av in zip(*(t[c].to_pylist() for c in ('ticker', 'ex_date', 'price_divisor', 'available_utc'))):
        if pd_ and (best.get((tk, ex)) is None or av >= best[(tk, ex)][1]):
            best[(tk, ex)] = (pd_, av)
    out = {}
    for (tk, ex), (pd_, _) in best.items():
        out.setdefault(tk, []).append((ex, pd_))
    return out


def _div(spl, d):
    f = 1.0
    for ex, x in spl:
        if ex > d:
            f *= x
    return f


_BYTES = {}   # fp -> ((mtime_ns, size), bytes). The year files are re-read on every request; hold the bytes, not the decoded table (~4x larger).
_BYTES_MAX = int(os.environ.get('QF_STOCK_DAY_CACHE_FILES', '2'))


def _pf(fp):
    """ParquetFile over an in-memory copy of fp, re-read only when its (mtime, size) changes. Newest files kept, at most _BYTES_MAX."""
    import pyarrow as pa, pyarrow.parquet as pq
    st = os.stat(fp); key = (st.st_mtime_ns, st.st_size)
    hit = _BYTES.get(fp)
    if hit is None or hit[0] != key:
        with open(fp, 'rb') as fh:
            b = fh.read()
        if len(b) != st.st_size or os.stat(fp).st_mtime_ns != st.st_mtime_ns:   # file replaced mid-read: serve this read, do not cache it
            return pq.ParquetFile(pa.BufferReader(b))
        _BYTES.pop(fp, None); _BYTES[fp] = hit = (key, b)
        while len(_BYTES) > _BYTES_MAX:
            _BYTES.pop(next(iter(_BYTES)))
    return pq.ParquetFile(pa.BufferReader(hit[1]))


def _day_rows(clock, tickers=None, lo=None, hi=None):
    """[(ticker, date, o, h, l, c, v, n)] visible at clock for the ticker set (None = all) and date window."""
    import pyarrow.parquet as pq, pyarrow.compute as pc
    cols = ['date', 'ticker', 'o', 'h', 'l', 'c', 'v', 'transactions', 'visible_utc']
    best = {}
    # versioned rows (quantum-data restamp, massive 11-29 = visible._open_at): in force while visible <= clock < superseded_utc;
    # a row with retracted_utc set is never served. Columns absent from a year file = every row in force.
    for y in range(lo.year, hi.year + 1):
        fp = f'{DAY}/{y}.parquet'
        if not os.path.exists(fp):
            continue
        flt = [('date', '>=', lo.isoformat()), ('date', '<=', hi.isoformat())]
        if tickers:
            flt.append(('ticker', 'in', list(tickers)))
        f = _pf(fp)
        names = f.schema_arrow.names
        close = [c for c in ('superseded_utc', 'retracted_utc') if c in names]
        for g in range(f.metadata.num_row_groups):
            st = f.metadata.row_group(g).column(1).statistics   # ticker range prune
            if tickers and st is not None and st.has_min_max and (max(tickers) < st.min or min(tickers) > st.max):
                continue
            t = f.read_row_group(g, columns=cols + close)
            m = pc.and_(pc.greater_equal(t['date'], lo.isoformat()), pc.less_equal(t['date'], hi.isoformat()))
            if tickers:
                m = pc.and_(m, pc.is_in(t['ticker'], value_set=__import__('pyarrow').array(list(tickers))))
            t = t.filter(m)
            if not t.num_rows:
                continue
            t = t.filter(_vis(t['visible_utc'], clock))
            if 'retracted_utc' in close and t.num_rows:
                t = t.filter(pc.is_null(t['retracted_utc']))
            if 'superseded_utc' in close and t.num_rows:
                t = t.filter(pc.or_kleene(pc.is_null(t['superseded_utc']), pc.invert(_vis(t['superseded_utc'], clock))))
            for row in zip(*(t[c].to_pylist() for c in cols)):
                k = (row[1], row[0])
                if k not in best or row[8] >= best[k][8]:
                    best[k] = row
    return [(r[1], r[0], r[2], r[3], r[4], r[5], r[6], r[7]) for r in best.values()]


def _bar(tk, d, o, h, l, c, v, n, f, adjusted):
    if not adjusted:
        f = 1.0
    unsafe = d < UNSAFE_BEFORE
    return {'T': tk, 'o': o / f, 'h': h / f, 'l': l / f, 'c': c / f,
            'v': None if unsafe or v is None else v * f, 'n': None if unsafe else n,
            't': _day_ms(dt.date.fromisoformat(d))}


def _q(query):
    return {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}


def serve(r, query):
    q = _q(query)
    mx = RX_RANGE.fullmatch(r.path) or RX_PREV.fullmatch(r.path)
    if mx and mx.group(1).startswith('X:'):
        import crypto_aggs, replay
        return crypto_aggs.serve(r, query, q, RX_RANGE, RX_PREV, replay.pit_table())
    adjusted = q.get('adjusted', 'true').lower() != 'false'
    clock = r.clock_ns
    cd = _et_date(clock)
    rid = f'replay-{r.run}'
    m = RX_GROUPED.fullmatch(r.path)
    if m:
        if m.group(1) != 'us' or m.group(2) != 'stocks':
            return _ref(404, 'not_in_lane', f'grouped {m.group(1)}/{m.group(2)}: only us/stocks is served')
        try:
            d = dt.date.fromisoformat(m.group(3))
        except ValueError as e:
            return _ref(400, 'bad_query', str(e))
        if d > cd:
            return _ref(403, 'future_day', f'{d} is after the replay clock date {cd}')
        rows = _day_rows(clock, None, d, d)
        spl = _splits(clock, None) if adjusted else {}
        res = []
        for tk, ds, o, h, l, c, v, n in sorted(rows):
            b = _bar(tk, ds, o, h, l, c, v, n, _div(spl.get(tk, ()), ds), adjusted)
            res.append(b)
        if not res:
            return _ref(404, 'day_not_visible', f'no bars for {d} visible at the clock', day=str(d))
        return 200, {'status': 'OK', 'queryCount': len(res), 'resultsCount': len(res), 'adjusted': adjusted,
                     'results': res, 'request_id': rid}, dict(HDR_DAY)
    m = RX_PREV.fullmatch(r.path)
    if m:
        tk = m.group(1)
        rows = [x for x in _day_rows(clock, [tk], cd - dt.timedelta(days=14), cd - dt.timedelta(days=1))]
        if not rows:
            return _ref(404, 'ticker_not_visible', f'{tk}: no session before {cd} visible at the clock', ticker=tk)
        x = max(rows, key=lambda z: z[1])
        spl = _splits(clock, [tk]) if adjusted else {}
        b = _bar(*x, _div(spl.get(tk, ()), x[1]), adjusted)
        return 200, {'ticker': tk, 'status': 'OK', 'queryCount': 1, 'resultsCount': 1, 'adjusted': adjusted,
                     'results': [b], 'request_id': rid}, dict(HDR_DAY)
    m = RX_RANGE.fullmatch(r.path)
    tk, mult, span = m.group(1), int(m.group(2)), m.group(3)
    try:
        lo, hi = _date_arg(m.group(4)), _date_arg(m.group(5), True)
        order = q.get('sort', 'asc'); limit = int(q.get('limit', 5000))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('sort must be asc|desc, limit 1..50000')
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    W = {'minute': 60 * 10 ** 9, 'hour': 3600 * 10 ** 9}
    if span == 'day' and mult != 1 or span not in ('day', 'minute', 'hour') or (
            span != 'day' and not (1 <= mult and mult * W[span] <= 86400 * 10 ** 9 and (86400 * 10 ** 9) % (mult * W[span]) == 0)):
        return _ref(404, 'not_in_lane', f'range/{mult}/{span}: served: range/1/day, range/<n>/minute|hour with n*span dividing a day')
    hi = min(hi, cd)
    spl = _splits(clock, [tk]) if adjusted else {}
    if span == 'day':
        rows = _day_rows(clock, [tk], lo, hi) if lo <= hi else []
        res = [_bar(*x, _div(spl.get(tk, ()), x[1]), adjusted) for x in sorted(rows, key=lambda z: z[1])]
        hdr = dict(HDR_DAY)
    else:
        # 11-30 (thread-alpaca-1 q6x): the engine lane (wire_minute_v1) was never built and the old live engine is paused (Ben,
        # #quantum-navigator 11-30 02:36Z), so every session is served from vendor-final bars; v, vw, n stay null on all dates.
        try:
            res = _minutes(tk, lo, hi, clock, spl.get(tk, ()), adjusted, mult * W[span])
        except ValueError as e:
            return _ref(400, 'bad_query', str(e), HDR_MIN)
        hdr = dict(HDR_MIN)
    if order == 'desc':
        res.reverse()
    res = res[:limit]
    return 200, {'ticker': tk, 'status': 'OK', 'queryCount': len(res), 'resultsCount': len(res), 'adjusted': adjusted,
                 'results': res, 'request_id': rid}, hdr


def _minutes(tk, lo, hi, clock, spl, adjusted, width=60 * 10 ** 9):
    """Bars of `width` ns from vendor minutes: bucket k = ws - ws % width; visible at k + width + 60 s (= its last minute's
    ws + 120 s), so a 1-minute bar keeps the signed t + 120 s rule and a coarser bar is never served while forming."""
    import pyarrow.parquet as pq
    if (hi - lo).days > (31 if width < 3600 * 10 ** 9 else 366):
        raise ValueError('range is limited to 31 days per call for minute spans, 366 for hour spans')
    lag = MIN_LAG_NS - 60 * 10 ** 9
    b = {}
    d = lo
    while d <= hi:
        fp = f'{MINUTE}/ticker={tk}/year_month={d:%Y-%m}/{d}.parquet'
        if os.path.exists(fp):
            t = pq.ParquetFile(fp).read(columns=['open', 'high', 'low', 'close', 'window_start'])
            f = _div(spl, d.isoformat()) if adjusted else 1.0
            for o, h, l, c, ws in sorted(zip(*(t[x].to_pylist() for x in ('open', 'high', 'low', 'close', 'window_start'))), key=lambda z: z[4]):
                k = ws - ws % width
                if k + width + lag > clock:
                    continue
                x = b.get(k)
                if x is None:
                    b[k] = [o / f, h / f, l / f, c / f]
                else:
                    x[1] = max(x[1], h / f); x[2] = min(x[2], l / f); x[3] = c / f
        d += dt.timedelta(days=1)
    return [{'o': x[0], 'h': x[1], 'l': x[2], 'c': x[3], 'v': None, 'vw': None, 'n': None, 't': k // 10 ** 6} for k, x in sorted(b.items())]


def _holiday(d):
    return d.isoformat() in ('2026-11-26', '2026-12-25', '2027-01-01', '2027-01-18', '2027-02-15')
