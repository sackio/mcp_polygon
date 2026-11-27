"""Crypto aggregates (X:*) for the REST replay door, from vendor final minute bars (zticker global_crypto/minute_aggs_v1, UTC day files).
quantum-reviewer 11-27 20:11, PROVISIONAL (confirmed by the capture-vs-final diff once 5 overlap days exist):
  minute bar starting t visible at t + 120 s (bar end + 60 s), MODELLED; a coarser bar (n minutes / n hours) is built from the minutes and
  visible at its end + 60 s; a day bar (UTC day D) at D+1 00:00 UTC + 120 s. o/h/l/c served; v, vw, n null. No forming bar.
Gated by its own registry entry massive_rest_crypto_aggs (451 until it has a pit_from at or before the clock). Never adjusted.
Served: /v2/aggs/ticker/X:<PAIR>/range/<m>/minute|hour|day/<from>/<to> (from/to = UTC dates or ms) and /v2/aggs/ticker/X:<PAIR>/prev."""
import datetime as dt, os, re

ROOT = os.environ.get('QF_ZTICKER_CRYPTO_MINUTE', '/mnt/nas/data/quantum/zticker/global_crypto/minute_aggs_v1')
DS = 'massive_rest_crypto_aggs'
HDR = {'X-QF-Lane': 'zticker global_crypto/minute_aggs_v1 (vendor final)', 'X-QF-Asof-Stamp': 'bar end + 60 s (day: + 120 s) MODELLED provisional',
       'X-QF-Unsafe-Fields': 'v,vw,n null'}
NS, M = 10 ** 9, 60 * 10 ** 9
SPAN = {'minute': M, 'hour': 60 * M, 'day': 1440 * M}
_DIR = {}


def _ref(status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, dict(HDR)


def _dir(tk):
    """vendor X:BTCUSD -> zticker dir ticker=X:BTC-USD (index built once from the lane's directory names)."""
    if not _DIR:
        for n in os.listdir(ROOT):
            if n.startswith('ticker='):
                _DIR[n[7:].replace('-', '')] = n
    return _DIR.get(tk)


def _date(v):
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v):
        return dt.date.fromisoformat(v)
    if re.fullmatch(r'\d{10,13}', v):
        n = int(v) * 10 ** (13 - len(v))
        return dt.datetime.fromtimestamp(n / 1000, dt.timezone.utc).date()
    raise ValueError(f'bad date {v!r}: YYYY-MM-DD or ms')


def _minutes(d_dir, lo, hi):
    import pyarrow.parquet as pq
    out, d = [], lo
    while d <= hi:
        fp = f'{ROOT}/{d_dir}/year_month={d:%Y-%m}/{d}.parquet'
        if os.path.exists(fp):
            t = pq.ParquetFile(fp).read(columns=['window_start', 'open', 'high', 'low', 'close'])
            out.extend(zip(*(t[c].to_pylist() for c in ('window_start', 'open', 'high', 'low', 'close'))))
        d += dt.timedelta(days=1)
    out.sort()
    return out


def bars(tk, mult, span, lo, hi, clock):
    """Full buckets of mult*span from vendor minutes on UTC days lo..hi, visible at the clock."""
    dd = _dir(tk)
    if dd is None:
        raise LookupError(f'{tk} is not in the crypto minute lane')
    w = mult * SPAN[span]; lag = 2 * M if span == 'day' else M
    b = {}
    for ws, o, h, l, c in _minutes(dd, lo, hi):
        k = ws - ws % w
        if k not in b:
            b[k] = [o, h, l, c]
        else:
            x = b[k]; x[1] = max(x[1], h); x[2] = min(x[2], l); x[3] = c
    return [{'o': x[0], 'h': x[1], 'l': x[2], 'c': x[3], 'v': None, 'vw': None, 'n': None, 't': k // 10 ** 6}
            for k, x in sorted(b.items()) if k + w + lag <= clock]


def serve(r, query, q, rx_range, rx_prev, pit):
    clock = r.clock_ns
    pf = pit.get(DS)
    if pf is None:
        return _ref(451, 'no_pit_from', f'{DS} has no registry entry or no pit_from')
    if clock < pf:
        return _ref(451, 'before_pit_from', f'clock is before pit_from of {DS}', rule=12)
    rid = f'replay-{r.run}'
    cd = dt.datetime.fromtimestamp(clock / NS, dt.timezone.utc).date()
    m = rx_prev.fullmatch(r.path)
    try:
        if m:
            tk = m.group(1)
            res = bars(tk, 1, 'day', cd - dt.timedelta(days=7), cd - dt.timedelta(days=1), clock)[-1:]
            if not res:
                return _ref(404, 'ticker_not_visible', f'{tk}: no UTC day before {cd} visible at the clock', ticker=tk)
            return 200, {'ticker': tk, 'status': 'OK', 'queryCount': 1, 'resultsCount': 1, 'adjusted': False, 'results': res, 'request_id': rid}, dict(HDR)
        m = rx_range.fullmatch(r.path)
        tk, mult, span = m.group(1), int(m.group(2)), m.group(3)
        if span not in SPAN or not 1 <= mult <= {'minute': 1440, 'hour': 24, 'day': 1}[span] or SPAN[span] * mult > SPAN['day'] or (SPAN['day'] % (SPAN[span] * mult)):
            return _ref(404, 'not_in_lane', f'range/{mult}/{span}: served spans divide a UTC day (minute, hour, 1 day)')
        lo, hi = _date(m.group(4)), min(_date(m.group(5)), cd)
        if (hi - lo).days > (31 if span == 'minute' else 366):
            raise ValueError('range too long: 31 days for minute, 366 for hour/day')
        order = q.get('sort', 'asc'); limit = int(q.get('limit', 5000))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('sort must be asc|desc, limit 1..50000')
        res = bars(tk, mult, span, lo, hi, clock) if lo <= hi else []
    except LookupError as e:
        return _ref(404, 'ticker_not_in_lane', str(e))
    except ValueError as e:
        return _ref(400, 'bad_query', str(e))
    if order == 'desc':
        res.reverse()
    res = res[:limit]
    return 200, {'ticker': tk, 'status': 'OK', 'queryCount': len(res), 'resultsCount': len(res), 'adjusted': False, 'results': res, 'request_id': rid}, dict(HDR)
