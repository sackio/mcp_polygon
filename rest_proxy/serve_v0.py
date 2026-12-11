"""serve() for the REST replay door (QF_REPLAY_SERVE=serve_v0; replay.py imports it). massive/p6f, thread-quantum-engine-12 54dad84e.

Built today: GET /v3/quotes/O:<OCC> on a past session D from quantum-data's opra-quotes-sampled-v1
(/mnt/overflow/quantum-data/opra-quotes-sampled/<YYYY>/<MM>/<D>.parquet: the last NBBO of each minute per contract, NOT every quote).
  D = the ET date of `timestamp` (YYYY-MM-DD or ns) or of timestamp.gte/gt/lte/lt, else the clock's ET date.
  PIT clamp (quantum-reviewer 11-26): a minute-last row also says no later quote came that minute, so a row is served only
  when clock >= end of its minute ((minute + 1) * 60 s); a D after the clock's date is refused.
  Query: timestamp[.gte|.gt|.lte|.lt] (date, ISO or ns), order asc|desc (default desc, as the vendor), limit (default 1000, max 50000).
  Paging: next_url carries the cursor as timestamp.lt/gt of the last row returned.
Stock aggs (/v2/aggs range day|minute, prev, grouped) are served by stock_aggs.py, crypto aggs by crypto_aggs.py, stock trades
(/v3/trades/<T>) by stock_trades.py, stock quotes (/v3/quotes/<T>) by stock_quotes.py, option contracts (/v3/reference/options/contracts) by option_contracts.py,
splits, dividends and financials (/v3/reference/splits|dividends, /vX/reference/financials) by ref_pit.py,
Benzinga news/ratings/guidance and Treasury yields (/benzinga/v2/news, /benzinga/v1/ratings|guidance, /fed/v1/treasury-yields) by store_pit.py
from qf-store's as-of lookup
(each docstring has the rules).
Anything else is a NAMED refusal, never today's data: not_in_lane (path other than O: quotes), day_not_in_lane (no file for D),
contract_not_in_lane (contract absent from D's file), future_day (D after the clock).
Every answer carries X-QF-Lane and X-QF-Lane-Grain so a book can see it got minute-last samples."""
import datetime as dt, os, re, urllib.parse
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
LANE = os.environ.get('QF_OPRA_SAMPLED', '/mnt/overflow/quantum-data/opra-quotes-sampled')
LANE_HDR = {'X-QF-Lane': 'opra-quotes-sampled-v1', 'X-QF-Lane-Grain': 'minute-last NBBO per contract'}
COLS = ['minute', 'sip_timestamp', 'bid_price', 'ask_price', 'bid_size', 'ask_size']
RX = re.compile(r'/v3/quotes/(O:[A-Z0-9.]+)')


def _ref(status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, dict(LANE_HDR)


def _ns(v, end=False):
    """ns for a date (start of ET day, or end of it when end=True), an ISO time, or an integer ns."""
    if re.fullmatch(r'\d{10,19}', v):
        n = int(v); return n * 10 ** (19 - len(v)) if len(v) < 19 else n
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v):
        d = dt.datetime.combine(dt.date.fromisoformat(v), dt.time(), ET) + (dt.timedelta(days=1) if end else dt.timedelta())
        return int(d.timestamp()) * 10 ** 9 - (1 if end else 0)
    t = dt.datetime.fromisoformat(v.replace('Z', '+00:00'))
    return int((t if t.tzinfo else t.replace(tzinfo=ET)).timestamp() * 10 ** 9)


def _day(n):
    return dt.datetime.fromtimestamp(n / 1e9, ET).date()


def serve(r, query):
    import stock_aggs, ref_pit
    if stock_aggs.match(r.path):
        return stock_aggs.serve(r, query)
    import store_pit
    if store_pit.match(r.path):
        return store_pit.serve(r, query)
    if ref_pit.match(r.path):
        return ref_pit.serve(r, query)
    if r.path.startswith('/v3/trades/'):
        import stock_trades
        return stock_trades.serve(r, query)
    if r.path.startswith('/v3/reference/options/contracts'):
        import option_contracts
        return option_contracts.serve(r, query)
    if r.path.startswith('/v3/quotes/') and not r.path.startswith('/v3/quotes/O:'):
        import stock_quotes
        return stock_quotes.serve(r, query)
    m = RX.fullmatch(r.path)
    if not m:
        return _ref(404, 'not_in_lane', f'{r.path}: the replay door serves only /v3/quotes/O:<contract> today', path=r.path)
    tk = m.group(1)
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    try:
        lo, hi = None, r.clock_ns
        if 'timestamp' in q:
            v = q['timestamp']
            lo, hi = (_ns(v), _ns(v, True)) if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v) else (_ns(v), _ns(v))
        for k, f in (('timestamp.gte', lambda v: _ns(v)), ('timestamp.gt', lambda v: _ns(v, True) + 1 if '-' in v and len(v) == 10 else _ns(v) + 1)):
            if k in q: lo = f(q[k]) if lo is None else max(lo, f(q[k]))
        for k, f in (('timestamp.lte', lambda v: _ns(v, True)), ('timestamp.lt', lambda v: _ns(v) - 1)):
            if k in q: hi = min(hi, f(q[k]))
        order = q.get('order', 'desc'); limit = int(q.get('limit', 1000))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('order must be asc|desc, limit 1..50000')
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    hi = min(hi, r.clock_ns)
    D = _day(lo) if lo is not None else _day(hi)
    if D > _day(r.clock_ns):
        return _ref(403, 'future_day', f'{D} is after the replay clock date {_day(r.clock_ns)}')
    lo = lo if lo is not None else _ns(D.isoformat())
    fp = f'{LANE}/{D:%Y}/{D:%m}/{D}.parquet'
    if not os.path.exists(fp):
        return _ref(404, 'day_not_in_lane', f'no opra-quotes-sampled file for {D}', day=str(D))
    import pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
    f = pq.ParquetFile(fp); parts = []
    for g in range(f.metadata.num_row_groups):
        t = f.read_row_group(g, columns=['ticker'] + COLS)
        t = t.filter(pc.equal(t['ticker'], tk))
        if t.num_rows: parts.append(t.drop(['ticker']))
    t = pa.concat_tables(parts) if parts else None
    if t is not None:   # only rows whose minute ended by the clock exist for this request
        t = t.filter(pc.less_equal(pc.multiply(pc.add(t['minute'], 1), 60 * 10 ** 9), r.clock_ns))
    if t is None or not t.num_rows:
        # One answer for "not in the lane" and "in the lane but not quoted yet": the lane keeps a contract only if it is
        # quoted somewhere on D, so telling the two apart before the clock would leak D's later quotes.
        return _ref(404, 'contract_not_in_lane', f'{tk}: no sampled rows on {D} up to the clock (not in the lane, or not quoted yet)', day=str(D))
    ts = t['sip_timestamp']
    t = t.filter(pc.and_(pc.greater_equal(ts, lo), pc.less_equal(ts, hi))).drop(['minute'])
    t = t.sort_by([('sip_timestamp', 'ascending' if order == 'asc' else 'descending')])
    out = t.slice(0, limit).to_pylist()
    body = {'status': 'OK', 'request_id': f'replay-{r.run}', 'results': out}
    if t.num_rows > limit:
        last = out[-1]['sip_timestamp']
        nq = {'order': order, 'limit': limit, ('timestamp.lt' if order == 'desc' else 'timestamp.gt'): last,
              ('timestamp.gte' if order == 'desc' else 'timestamp.lte'): lo if order == 'desc' else hi}
        body['next_url'] = f'/_replay/v0{r.path}?' + urllib.parse.urlencode(nq)
    return 200, body, dict(LANE_HDR)
