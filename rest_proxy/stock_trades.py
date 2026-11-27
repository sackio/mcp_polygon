"""Stock trades for the REST replay door: GET /v3/trades/<T> on a past session D, from the vendor trades flatfile per ticker
(zticker us_stocks_sip/trades_v1/ticker=<T>/year_month=<YYYY-MM>/<D>.parquet). quantum-reviewer 11-27 20:11, PROVISIONAL:
  a trade is visible at sip_timestamp + 1 s, MODELLED (never participant_timestamp or trf_timestamp); rows with correction != 0 are
  dropped (the flatfile carries the corrected state, not known at sip time); late / out-of-sequence condition codes keep sip_timestamp.
  Confirmation: capture-vs-flatfile diff (quantum-data; AAPL/NVDA/TSLA from wire-keep, the served universe once the trades capture has 5 days).
Gated by registry entry massive_rest_stock_trades (the contract's trades_v3 row admits on its pit_from).
  D = the ET date of timestamp (YYYY-MM-DD or ns) or of timestamp.gte/gt/lte/lt, else the clock's ET date; a D after the clock is refused.
  Query: timestamp[.gte|.gt|.lte|.lt], order asc|desc (default desc), limit (default 1000, max 50000); next_url pages on sip_timestamp.
Named refusals: day_not_in_lane, ticker_not_in_lane, future_day, bad_query."""
import os, re, urllib.parse
import serve_v0 as S

ROOT = os.environ.get('QF_ZTICKER_TRADES', '/mnt/nas/data/quantum/zticker/us_stocks_sip/trades_v1')
LAG_NS = 10 ** 9
HDR = {'X-QF-Lane': 'zticker us_stocks_sip/trades_v1 (vendor flatfile)', 'X-QF-Asof-Stamp': 'sip_timestamp + 1 s MODELLED provisional',
       'X-QF-Dropped': 'correction != 0'}
RX = re.compile(r'/v3/trades/([^/:]+)')
COLS = ['conditions', 'correction', 'exchange', 'id', 'participant_timestamp', 'price', 'sequence_number', 'sip_timestamp', 'size', 'tape',
        'trf_id', 'trf_timestamp']


def _ref(status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, dict(HDR)


def serve(r, query):
    m = RX.fullmatch(r.path)
    if not m:
        return _ref(404, 'not_in_lane', f'{r.path}: stock trades are served for plain tickers only')
    tk = m.group(1)
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    try:
        lo, hi = None, r.clock_ns - LAG_NS
        if 'timestamp' in q:
            v = q['timestamp']
            lo, hi2 = (S._ns(v), S._ns(v, True)) if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v) else (S._ns(v), S._ns(v))
            hi = min(hi, hi2)
        for k, f in (('timestamp.gte', lambda v: S._ns(v)), ('timestamp.gt', lambda v: S._ns(v, True) + 1 if '-' in v and len(v) == 10 else S._ns(v) + 1)):
            if k in q: lo = f(q[k]) if lo is None else max(lo, f(q[k]))
        for k, f in (('timestamp.lte', lambda v: S._ns(v, True)), ('timestamp.lt', lambda v: S._ns(v) - 1)):
            if k in q: hi = min(hi, f(q[k]))
        order = q.get('order', 'desc'); limit = int(q.get('limit', 1000))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('order must be asc|desc, limit 1..50000')
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    D = S._day(lo) if lo is not None else S._day(min(hi, r.clock_ns))
    if D > S._day(r.clock_ns):
        return _ref(403, 'future_day', f'{D} is after the replay clock date {S._day(r.clock_ns)}')
    lo = lo if lo is not None else S._ns(D.isoformat())
    hi = min(hi, S._ns(D.isoformat(), True))
    td = f'{ROOT}/ticker={tk}'
    if not os.path.isdir(td):
        return _ref(404, 'ticker_not_in_lane', f'{tk} is not in the trades lane', ticker=tk)
    fp = f'{td}/year_month={D:%Y-%m}/{D}.parquet'
    if not os.path.exists(fp):
        return _ref(404, 'day_not_in_lane', f'no trades file for {tk} on {D}', day=str(D))
    import pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
    f = pq.ParquetFile(fp); parts = []
    for g in range(f.metadata.num_row_groups):
        t = f.read_row_group(g, columns=COLS)
        ts = t['sip_timestamp']
        t = t.filter(pc.and_(pc.and_(pc.greater_equal(ts, lo), pc.less_equal(ts, hi)), pc.equal(t['correction'], 0)))
        if t.num_rows: parts.append(t)
    t = pa.concat_tables(parts) if parts else None
    rows = [] if t is None else t.sort_by([('sip_timestamp', 'ascending' if order == 'asc' else 'descending')]).slice(0, limit + 1).to_pylist()
    more = len(rows) > limit; rows = rows[:limit]
    for x in rows:
        x['conditions'] = [int(c) for c in x['conditions'].split(',')] if x.get('conditions') else []
    body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'results': rows}
    if more:
        last = rows[-1]['sip_timestamp']
        nq = {'order': order, 'limit': limit, ('timestamp.lt' if order == 'desc' else 'timestamp.gt'): last,
              ('timestamp.gte' if order == 'desc' else 'timestamp.lte'): lo if order == 'desc' else hi}
        body['next_url'] = f'/_replay/v0{r.path}?' + urllib.parse.urlencode(nq)
    return 200, body, dict(HDR)
