"""Benzinga news/ratings/guidance and Treasury yields on the REST replay door, answered by qf-store's as-of lookup at the run's clock
(quantum-navigator 12-11 21:48Z, Ben #quantum-navigator 21:42Z: the Massive REST API is one store, the mediated door; the registry copies
are its backing, not a vendor passthrough; plan:P20). The as-of rule is NOT re-implemented here: qf-store (qfdata.asof.store_door,
POST $QF_STORE_URL mode=point, as_of_ns = clock) returns only rows with available_at <= clock, newest version visible at the clock.
This module maps vendor query params to the store's event_time window and shapes the rows as the vendor does.

  /benzinga/v2/news          benzinga_news_headlines_v2_intraday (from 2026-11-15; key article_id, tickers exploded per row and regrouped
                             here). published[.gte|.gt|.lte|.lt] (date, ISO or ms), tickers / tickers.any_of (comma list), order asc|desc
                             (default desc), limit (default 10, max 50000). With no published bound the window is the 7 days before the clock.
  /benzinga/v1/ratings       benzinga_ratings_vintages_v1 (from 2026-11-15; a rating revised in place after the clock shows its earlier
                             vintage). date[.gte|.gt|.lte|.lt], ticker / ticker.any_of, order, limit (default 100, max 50000).
  /benzinga/v1/guidance      benzinga_guidance_vintages_v1, same params.
  /fed/v1/treasury-yields    treasury_yields_daily (from 1962). date[...], order, limit (default 100, max 50000).
No date bound on ratings/guidance/treasury = the 30 days before the clock. Refusals are named and carry the store's own refusal:
store_refused (qf-store refused: before pit_from, beyond frontier, retired, ...), store_unreachable, bad_query. X-QF-Shape says
the answer is the store's rows in the vendor's field names; `next_url` is not issued (narrow the window instead)."""
import datetime as dt, json, os, re, urllib.parse, urllib.request
from zoneinfo import ZoneInfo

ET = ZoneInfo('America/New_York')
URL = os.environ.get('QF_STORE_URL', 'http://192.168.0.100:30791/req')
DAY = 86400 * 10 ** 9
P = {'/benzinga/v2/news': ('benzinga_news_headlines_v2_intraday', 'published', 10, 7),
     '/benzinga/v1/ratings': ('benzinga_ratings_vintages_v1', 'date', 100, 30),
     '/benzinga/v1/guidance': ('benzinga_guidance_vintages_v1', 'date', 100, 30),
     '/fed/v1/treasury-yields': ('treasury_yields_daily', 'date', 100, 30)}
DROP = {'row_hash', 'baseline', 'captured_at', 'landed_at', 'event_time', 'available_at', 'revisable_until', 'part', 'seq', 'version', 'src'}
RESERVED = ('event_time', 'available_at', 'revisable_until', 'part')


def match(path):
    return path in P


def _hdr(store):
    return {'X-QF-Lane': store, 'X-QF-Shape': 'qf-store as-of rows in vendor field names (no next_url)'}


def _ref(store, status, code, msg, **kw):
    return status, {'status': 'ERROR', 'refused': code, 'message': msg, **kw}, _hdr(store)


def _ns(v, end=False):
    """ns UTC for a date (ET day start, or the last ns of that day when end), an ISO time, or ms/ns digits."""
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', v):
        d = dt.datetime.combine(dt.date.fromisoformat(v), dt.time(), ET)
        return int(d.timestamp()) * 10 ** 9 + (DAY - 1 if end else 0)
    if re.fullmatch(r'\d{10,19}', v):
        return int(v) * 10 ** (19 - len(v))
    t = dt.datetime.fromisoformat(v.replace('Z', '+00:00'))
    return int((t if t.tzinfo else t.replace(tzinfo=ET)).timestamp() * 10 ** 9)


def _store(req):
    import pyarrow.ipc as ipc
    r = urllib.request.Request(URL, data=json.dumps(req).encode(), headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(r, timeout=60) as h:
        meta = json.loads(h.headers.get('X-QF-Meta') or '{}'); b = h.read()
    return meta, (ipc.open_stream(b).read_all() if b else None)


def _val(v):
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    return v


def serve(r, query):
    store, tcol, dlimit, dback = P[r.path]
    q = {k: v[-1] for k, v in urllib.parse.parse_qs(query or '', keep_blank_values=True).items()}
    clock = r.clock_ns
    try:
        lo, hi = None, clock + 1
        if tcol in q:
            lo, hi = _ns(q[tcol]), min(hi, _ns(q[tcol], True) + 1)
        for k, f in ((f'{tcol}.gte', lambda v: _ns(v)), (f'{tcol}.gt', lambda v: _ns(v, True) + 1)):
            if k in q: lo = f(q[k]) if lo is None else max(lo, f(q[k]))
        for k, f in ((f'{tcol}.lte', lambda v: _ns(v, True) + 1), (f'{tcol}.lt', lambda v: _ns(v))):
            if k in q: hi = min(hi, f(q[k]))
        if lo is None:
            lo = clock - dback * DAY
        order = q.get('order', 'desc'); limit = int(q.get('limit', dlimit))
        if order not in ('asc', 'desc') or not 1 <= limit <= 50000:
            raise ValueError('order must be asc|desc, limit 1..50000')
        tk = q.get('tickers') or q.get('tickers.any_of') or q.get('ticker') or q.get('ticker.any_of')
        tks = {t.strip().upper() for t in tk.split(',') if t.strip()} if tk else None
    except ValueError as e:
        return _ref(store, 400, 'bad_query', str(e))
    if hi <= lo:
        return 200, {'status': 'OK', 'results': [], 'count': 0}, _hdr(store)
    try:
        meta, t = _store({'store': store, 'mode': 'point', 'as_of_ns': int(clock), 'window': [int(lo), int(hi)]})
    except OSError as e:
        return _ref(store, 503, 'store_unreachable', f'qf-store {URL}: {e}')
    if meta.get('refused'):
        return _ref(store, 422, 'store_refused', 'qf-store refused this read', store_refusal=meta['refused'])
    rows = []
    if t is not None and t.num_rows:
        names = [n[:-4] if n.endswith('_src') and n[:-4] in RESERVED + ('date',) else n for n in t.column_names]
        t = t.rename_columns(names) if len(set(names)) == len(names) else t
        rows = t.to_pylist()
    if r.path == '/benzinga/v2/news':
        by = {}
        for o in rows:
            a = by.setdefault(o['article_id'], {'benzinga_id': o['article_id'], 'published': _val(o.get('published_at')), 'title': o.get('title'),
                                                'teaser': o.get('teaser'), 'channels': o.get('channels'), 'tags': o.get('tags'), 'tickers': []})
            if o.get('ticker') and o['ticker'] not in a['tickers']:
                a['tickers'].append(o['ticker'])
        out = [a for a in by.values() if not tks or tks & set(a['tickers'])]
        key = lambda a: a['published'] or ''
    else:
        out = [{k: _val(v) for k, v in o.items() if k not in DROP} for o in rows]
        if tks:
            out = [o for o in out if str(o.get('ticker') or '').upper() in tks]
        key = lambda o: (str(o.get('date') or ''), str(o.get('time') or ''))
    out.sort(key=key, reverse=(order == 'desc'))
    out = out[:limit]
    return 200, {'status': 'OK', 'results': out, 'count': len(out), 'as_of_ns': int(clock),
                 'granted_window': meta.get('granted_window'), 'frontier': meta.get('frontier')}, _hdr(store)
