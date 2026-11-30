"""Stock NBBO quotes for the REST replay door: GET /v3/quotes/<T> on a past session D, from the vendor quotes flatfile per ticker
(zticker us_stocks_sip/quotes_v1/ticker=<T>/year_month=<YYYY-MM>/<D>.parquet). quantum-reviewer 11-30 12:13Z, PROVISIONAL:
  a quote is visible when sip_timestamp + 1 s <= clock, MODELLED (never participant_timestamp or trf_timestamp); served on every
  session, no pit_from floor beyond the lane's first file. Conditions: the range is clamped to the clock; next_url never pages past
  it (every page re-clamps, and its bounds are inside the clamped range); a query with no explicit bounds is refused, never served
  up to now: give timestamp=<date|ns|ISO>, or both a lower (timestamp.gte|gt) and an upper (timestamp.lte|lt) bound.
Gated by registry entry massive_rest_stock_quotes (the contract's quotes_v3 row admits on its pit_from).
  D = the ET date of the lower bound; the range must sit inside D. A D after the clock's date is refused.
  Query: timestamp[.gte|.gt|.lte|.lt], order asc|desc (default desc), limit (default 1000, max 50000); next_url pages on sip_timestamp.
Named refusals: unbounded_query, cross_day, day_not_in_lane, ticker_not_in_lane, future_day, bad_query."""
import os, re, urllib.parse
import serve_v0 as S

ROOT = os.environ.get('QF_ZTICKER_QUOTES', '/mnt/nas/data/quantum/zticker/us_stocks_sip/quotes_v1')
LAG_NS = 10 ** 9
HDR = {'X-QF-Lane': 'zticker us_stocks_sip/quotes_v1 (vendor flatfile)', 'X-QF-Asof-Stamp': 'sip_timestamp + 1 s MODELLED provisional'}
RX = re.compile(r'/v3/quotes/([^/:]+)')
COLS = ['ask_exchange', 'ask_price', 'ask_size', 'bid_exchange', 'bid_price', 'bid_size', 'conditions', 'indicators',
        'participant_timestamp', 'sequence_number', 'sip_timestamp', 'tape', 'trf_timestamp']


def _ref(status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, dict(HDR)


def _ints(s):
    return [int(c) for c in s.split(',')] if s else []


def serve(r, query):
    m = RX.fullmatch(r.path)
    if not m:
        return _ref(404, 'not_in_lane', f'{r.path}: stock quotes are served for plain tickers only')
    tk = m.group(1)
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    has_lo = any(k in q for k in ('timestamp.gte', 'timestamp.gt'))
    has_hi = any(k in q for k in ('timestamp.lte', 'timestamp.lt'))
    if 'timestamp' not in q and not (has_lo and has_hi):
        return _ref(400, 'unbounded_query', 'give timestamp=<date|ns|ISO>, or both a lower and an upper timestamp bound; '
                    'an open-ended query is not served up to the clock')
    try:
        lo, hi = None, None
        if 'timestamp' in q:
            v = q['timestamp']
            lo, hi = (S._ns(v), S._ns(v, True)) if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v) else (S._ns(v), S._ns(v))
        for k, f in (('timestamp.gte', lambda v: S._ns(v)), ('timestamp.gt', lambda v: S._ns(v, True) + 1 if '-' in v and len(v) == 10 else S._ns(v) + 1)):
            if k in q: lo = f(q[k]) if lo is None else max(lo, f(q[k]))
        for k, f in (('timestamp.lte', lambda v: S._ns(v, True)), ('timestamp.lt', lambda v: S._ns(v) - 1)):
            if k in q: hi = f(q[k]) if hi is None else min(hi, f(q[k]))
        order = q.get('order', 'desc'); limit = int(q.get('limit', 1000))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('order must be asc|desc, limit 1..50000')
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    D = S._day(lo)
    if D > S._day(r.clock_ns):
        return _ref(403, 'future_day', f'{D} is after the replay clock date {S._day(r.clock_ns)}')
    if hi > S._ns(D.isoformat(), True):
        return _ref(400, 'cross_day', f'the range must sit inside one ET session date ({D}); page day by day', day=str(D))
    hi = min(hi, r.clock_ns - LAG_NS)   # clamp: a quote is visible when sip_timestamp + 1 s <= clock
    td = f'{ROOT}/ticker={tk}'
    if not os.path.isdir(td):
        return _ref(404, 'ticker_not_in_lane', f'{tk} is not in the quotes lane', ticker=tk)
    fp = f'{td}/year_month={D:%Y-%m}/{D}.parquet'
    if not os.path.exists(fp):
        return _ref(404, 'day_not_in_lane', f'no quotes file for {tk} on {D}', day=str(D))
    body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'results': []}
    if hi < lo:
        return 200, body, dict(HDR)
    import pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
    f = pq.ParquetFile(fp); parts = []
    for g in range(f.metadata.num_row_groups):
        st = f.metadata.row_group(g).column(f.schema_arrow.get_field_index('sip_timestamp')).statistics
        if st is not None and st.has_min_max and (st.max < lo or st.min > hi):
            continue
        t = f.read_row_group(g, columns=COLS)
        ts = t['sip_timestamp']
        t = t.filter(pc.and_(pc.greater_equal(ts, lo), pc.less_equal(ts, hi)))
        if t.num_rows: parts.append(t)
    t = pa.concat_tables(parts) if parts else None
    rows = [] if t is None else t.sort_by([('sip_timestamp', 'ascending' if order == 'asc' else 'descending')]).slice(0, limit + 1).to_pylist()
    more = len(rows) > limit; rows = rows[:limit]
    for x in rows:
        x['conditions'] = _ints(x.get('conditions')); x['indicators'] = _ints(x.get('indicators'))
    body['results'] = rows
    if more:   # bounds stay inside [lo, hi], and hi is already clamped to the clock, so no page can reach past it
        last = rows[-1]['sip_timestamp']
        nq = {'order': order, 'limit': limit}
        if order == 'desc': nq.update({'timestamp.gte': lo, 'timestamp.lt': last})
        else: nq.update({'timestamp.gt': last, 'timestamp.lte': hi})
        body['next_url'] = f'/_replay/v0{r.path}?' + urllib.parse.urlencode(nq)
    return 200, body, dict(HDR)
