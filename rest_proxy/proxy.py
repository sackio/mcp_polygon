#!/usr/bin/env python3
"""rest_proxy: a logging pass-through to Massive (api.polygon.io == api.massive.com) for books that call REST directly.

Books swap only their base URL: http://192.168.1.168:24402/v2/aggs/... instead of https://api.polygon.io/v2/aggs/...
- The key is added here (MASSIVE_API_KEY from this repo's server4 .env); any apiKey the caller sends is dropped.
- The caller names itself with an `X-Book-Label` header (or a `label=` query param, stripped before forwarding).
- Every call is logged as one JSON line to $REST_PROXY_LOG (server4 local disk): ts, label, client, method, path
  (query params stripped), status, bytes, ms. Never the key, never the query string.
- `next_url` links in JSON bodies are rewritten to point back here, so pagination stays on the proxy and stays logged.
Why: Ben #quantum-navigator 2026-11-18 09:52 (books register what they read; tradedesk 11-18 asked for this route).
Stdlib only, GET/HEAD only (Massive REST is read-only).
Replay: the REST replay door (rest_proxy/replay.py) listens on its OWN port, REST_PROXY_REPLAY_PORT (24403), which answers
/_replay/v0/... and 404 to every other path; the live port never serves it (quantum-reviewer 11-21: a replay pod may
reach only the door's port, and NetworkPolicy cannot filter by path). Replay log lines add code and run, never a token.
qf-md-serve (massive/p6n, thread-quantum-engine-12): a call carrying `X-QF-MD: 1` asks quantum-engine's md-serve
($REST_PROXY_MD) first; a 404 whose status is not_served/not_covered/not_found, any other error, or a 2 s timeout falls
through to the vendor. Alpaca-shaped paths (/v2/stocks/..., /v1beta3/crypto/...) go to md-serve only, opted in or not:
there is no vendor behind them here, so md-serve's answer is returned as is. Log field md = hit|fallthrough|bypass|only.
Day-bar restamp (massive/p0in, quantum-navigator yes 12-08 14:37Z): from the 2026-12-07 bar the vendor stamps 1/day bars
at 02:00Z (21:00 ET the day before) instead of 05:00Z/04:00Z (midnight ET). On vendor answers to
/v2/aggs/ticker/<T>/range/<n>/day|week|month/... (not X: crypto or C: forex, whose days are UTC), every bar's t is set to 00:00 America/New_York of t's UTC date, and the
vendor's own t is kept in t_vendor. Bars already at midnight ET come out with the same t. Log field restamped = bars moved.
Splits (split_dups.py, 12-23): /v3/reference/splits answers one row per real event; log field split_dups = rows removed.
as=ws (quantum-navigator ASSIGN 12-10 09:51Z, Ben D3 12-08: refill a socket drop over REST): /v3/trades/<T> and /v3/quotes/<T>
with `as=ws` return the vendor rows as the stocks socket's own T / Q event objects, every next_url page followed here (cap
WS_MAX_PAGES), sorted by q. Mapping (docs websocket/stocks/trades|quotes; sequence_number, share sizes and t = floor(sip_timestamp
/ 1e6) MEASURED equal to quantum-engine's wire capture 2026-12-02 on TSLA quotes and AAPL trades): T: x exchange, i id, z tape,
p price, s size (int), ds decimal_size (the vendor's string), c conditions, t sip ms, pt participant ms, q sequence_number,
trfi trf_id, trft trf ms. Q: bx/bp/bs bid, ax/ap/as ask (omitted when the vendor row has none), c conditions[0], i indicators,
t, pt, q, z. A field the vendor row lacks is omitted, as the socket omits it. Log field ws = events returned.
"""
import threading
import datetime, http.server, json, os, re, socketserver, sys, time, urllib.error, urllib.parse, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import split_dups
from zoneinfo import ZoneInfo

UPSTREAM = os.environ.get('REST_PROXY_UPSTREAM', 'https://api.polygon.io')
KEY = os.environ.get('MASSIVE_API_KEY') or os.environ.get('POLYGON_API_KEY') or ''
PORT = int(os.environ.get('REST_PROXY_PORT', '24402'))
LOG = os.environ.get('REST_PROXY_LOG', '/state/rest_calls.jsonl')
LOG_CAP = int(os.environ.get('REST_PROXY_LOG_CAP', str(256 << 20)))
PUBLIC = os.environ.get('REST_PROXY_PUBLIC', f'http://192.168.1.168:{PORT}')  # server4 by IP: not every pod resolves 'server4'
HOSTS = (b'https://api.polygon.io', b'https://api.massive.com')
TIMEOUT = 60
MD = os.environ.get('REST_PROXY_MD', '').rstrip('/')
MD_TIMEOUT = 2
MD_MISS = {'not_served', 'not_covered', 'not_found'}
ALPACA = ('/v2/stocks/', '/v2/stocks?', '/v1beta3/crypto/')
REPLAY = None
NY = ZoneInfo('America/New_York')
WSRX = re.compile(r'^/v3/(trades|quotes)/([^/:]+)$')
WS_MAX_PAGES = int(os.environ.get('REST_PROXY_WS_MAX_PAGES', '50'))


def _ms(ns):
    return None if ns is None else int(ns) // 10 ** 6


def ws_event(kind, sym, r):
    """One vendor /v3 trades|quotes row as the stocks socket's T|Q event object (fields the row lacks are omitted)."""
    if kind == 'trades':
        sz = r.get('size')
        e = {'ev': 'T', 'sym': sym, 'x': r.get('exchange'), 'i': r.get('id'), 'z': r.get('tape'), 'p': r.get('price'),
             's': None if sz is None else int(sz), 'ds': r.get('decimal_size'),
             'c': r.get('conditions'), 't': _ms(r.get('sip_timestamp')), 'pt': _ms(r.get('participant_timestamp')),
             'q': r.get('sequence_number'), 'trfi': r.get('trf_id'), 'trft': _ms(r.get('trf_timestamp'))}
    else:
        c = r.get('conditions')
        e = {'ev': 'Q', 'sym': sym, 'bx': r.get('bid_exchange'), 'bp': r.get('bid_price'), 'bs': r.get('bid_size'),
             'ax': r.get('ask_exchange'), 'ap': r.get('ask_price'), 'as': r.get('ask_size'), 'c': c[0] if c else None,
             'i': r.get('indicators'), 't': _ms(r.get('sip_timestamp')), 'pt': _ms(r.get('participant_timestamp')),
             'q': r.get('sequence_number'), 'z': r.get('tape')}
        for side in ('b', 'a'):
            if not e[side + 'p']:
                e[side + 'p'] = e[side + 's'] = e[side + 'x'] = None
    return {k: v for k, v in e.items() if v is not None}


def _vendor(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'massive-rest-proxy/1', 'Accept-Encoding': 'identity'})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        return json.loads(r.read())


def ws_fetch(kind, sym, q):
    """Every page of the vendor answer as socket events, sorted by q. Raises on any non-200 page (caller maps to 502)."""
    url = UPSTREAM + f'/v3/{kind}/{urllib.parse.quote(sym)}?' + urllib.parse.urlencode(q + [('apiKey', KEY)])
    ev, pages = [], 0
    while url and pages < WS_MAX_PAGES:
        d = _vendor(url); pages += 1
        ev += [ws_event(kind, sym, r) for r in d.get('results') or []]
        nu = d.get('next_url')
        url = (nu + ('&' if '?' in nu else '?') + urllib.parse.urlencode({'apiKey': KEY})) if nu else None
    ev.sort(key=lambda e: e.get('q', 0))
    return ev, pages, bool(url)


DAYBAR = re.compile(r'^/v2/aggs/ticker/(?![XC]:)[^/]+/range/\d+/(day|week|month)/')


def restamp_daybars(body):
    """Return (body, n_moved). t -> 00:00 America/New_York of t's UTC date; original kept in t_vendor."""
    d = json.loads(body)
    res = d.get('results') if isinstance(d, dict) else None
    if not isinstance(res, list):
        return body, 0
    moved = 0
    for bar in res:
        t = bar.get('t') if isinstance(bar, dict) else None
        if not isinstance(t, int):
            continue
        day = datetime.datetime.fromtimestamp(t / 1000, datetime.timezone.utc).date()
        nt = int(datetime.datetime(day.year, day.month, day.day, tzinfo=NY).timestamp() * 1000)
        bar['t_vendor'] = t
        if nt != t:
            bar['t'] = nt
            moved += 1
    return json.dumps(d, separators=(',', ':')).encode(), moved

REPLAY_PORT = int(os.environ.get('REST_PROXY_REPLAY_PORT', '0'))
if REPLAY_PORT:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import replay as REPLAY


# The replay door reads archives (NAS, server5) in this process. Its reads get REPLAY_SLOTS threads and REPLAY_LIMIT_S each;
# a read stuck in a dead mount keeps its slot, so stuck threads stay bounded and the live port keeps its memory
# (system 12-19 54f3d391, massive/px2). Measured load: at most 17 at once, p99.9 25 s, max 133 s.
REPLAY_SLOTS = int(os.environ.get('REST_PROXY_REPLAY_SLOTS', '48'))
REPLAY_LIMIT_S = float(os.environ.get('REST_PROXY_REPLAY_LIMIT_S', '180'))
_replay_slots = threading.BoundedSemaphore(REPLAY_SLOTS)


def bounded_replay(fn):
    """(fn()'s result, None) or (None, refusal code) when no slot or no answer comes within REPLAY_LIMIT_S."""
    end = time.monotonic() + REPLAY_LIMIT_S
    if not _replay_slots.acquire(timeout=REPLAY_LIMIT_S):
        return None, 'archive_busy'
    out = []

    def go():
        try:
            out.append((fn(), None))
        except Exception as e:
            out.append((None, e))
        finally:
            _replay_slots.release()
    try:
        th = threading.Thread(target=go, daemon=True, name='replay-read')
        th.start()
    except BaseException:
        _replay_slots.release()
        raise
    th.join(max(0.01, end - time.monotonic()))
    if not out:
        return None, 'archive_timeout'
    if out[0][1] is not None:
        raise out[0][1]
    return out[0][0], None


class H(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *a):  # replaced by the JSON line in _log
        pass

    def _log(self, label, path, status, n, t0, extra=None):
        rec = {'ts': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'label': label, 'client': self.client_address[0],
               'method': self.command, 'path': path, 'status': status, 'bytes': n, 'ms': int((time.time() - t0) * 1000),
               **(extra or {})}
        try:
            try:  # cap (massive/p0it): past LOG_CAP bytes the log moves to .1 (one generation kept)
                if os.path.getsize(LOG) > LOG_CAP:
                    os.replace(LOG, LOG + '.1')
            except FileNotFoundError:
                pass
            with open(LOG, 'a') as f:
                f.write(json.dumps(rec) + '\n')
        except OSError as e:
            print('log write failed', e, file=sys.stderr, flush=True)

    def _send(self, status, body, ctype='application/json', headers=None):
        self.send_response(status)
        self.send_header('Content-Type', ctype)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def _replay(self, t0):
        u = urllib.parse.urlsplit(self.path)
        if REPLAY is None:
            return self._send(404, b'{"refused": "replay_disabled"}')
        n = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(n) if n else b''
        hdr = {k: v for k, v in self.headers.items()}
        hdr['_query'] = u.query

        def call():   # timing is thread-local in replay.py: read it on the thread that ran the request
            r = REPLAY.handle(self.command, u.path, hdr, body)
            tm = getattr(REPLAY._TL, 'timing', None) if hasattr(REPLAY, '_TL') else None
            return r, tm
        tm = None
        try:
            res, refused = bounded_replay(call)
            if refused:
                status, h, info = 503, {'Retry-After': '10'}, {'code': refused}
                out = json.dumps({'refused': refused, 'message': f'archive storage slow or away; limit {REPLAY_LIMIT_S:g} s'}).encode()
            else:
                ((status, out, h), info), tm = res
        except Exception as e:   # the door fails closed: an internal error is a refusal, never a forwarded call
            status, out, h, info = 500, json.dumps({'refused': 'door_error', 'message': type(e).__name__}).encode(), {}, {'code': 'door_error'}
        if tm:   # admit_ms / step_calls / step_ms from replay.py; the rest of ms is serve (12-12 stall triage)
            info = {**(info or {}), **tm}
        self._log(hdr.get('X-QF-Book') or hdr.get('X-QF-Replay-Book') or 'replay', u.path, status, len(out), t0, info)
        self._send(status, out, 'application/json', h)

    def do_POST(self):
        self._send(405, b'{"error": "read-only proxy"}')

    do_DELETE = do_POST

    def do_GET(self):
        t0 = time.time()
        u = urllib.parse.urlsplit(self.path)
        if u.path.startswith('/_replay/'):
            return self._send(404, b'{"refused": "replay_door_is_on_its_own_port"}')
        q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=True)]
        label = self.headers.get('X-Book-Label') or next((v for k, v in q if k == 'label'), '') or 'unlabelled'
        q = [(k, v) for k, v in q if k not in ('apiKey', 'label')]
        if u.path in ('/', '/healthz'):
            return self._send(200, b'{"ok": true}')
        alpaca = u.path.startswith(ALPACA) or u.path == '/v2/stocks'
        md = {'md': 'bypass'}
        if MD and (alpaca or (self.headers.get('X-QF-MD', '').strip() == '1' and ('as', 'ws') not in q)):
            murl = MD + u.path + ('?' + urllib.parse.urlencode(q) if q else '')
            try:
                with urllib.request.urlopen(urllib.request.Request(murl, method=self.command, headers={'User-Agent': 'massive-rest-proxy/1'}), timeout=MD_TIMEOUT) as r:
                    st, ct, b = r.status, r.headers.get('Content-Type', 'application/json'), r.read()
                why = None
            except urllib.error.HTTPError as e:
                st, ct, b = e.code, e.headers.get('Content-Type', 'application/json'), e.read()
                try:
                    code = str(json.loads(b).get('status', '')).lower()
                except Exception:
                    code = ''
                why = code if (st == 404 and code in MD_MISS) else f'http_{st}'
            except Exception as e:
                st, ct, b, why = 502, 'application/json', json.dumps({'error': f'qf-md-serve: {type(e).__name__}'}).encode(), type(e).__name__
            if alpaca:
                self._log(label, u.path, st, len(b), t0, {'md': 'only', **({'md_why': why} if why else {})})
                return self._send(st, b, ct, {'X-QF-MD-Source': 'qf-md-serve'})
            if why is None:
                self._log(label, u.path, st, len(b), t0, {'md': 'hit'})
                return self._send(st, b, ct, {'X-QF-MD-Source': 'qf-md-serve'})
            md = {'md': 'fallthrough', 'md_why': why}
        elif alpaca:
            self._log(label, u.path, 503, 0, t0, {'md': 'only', 'md_why': 'no REST_PROXY_MD'})
            return self._send(503, b'{"error": "qf-md-serve not configured on this proxy"}')
        if not KEY:
            self._log(label, u.path, 500, 0, t0, md)
            return self._send(500, b'{"error": "proxy has no MASSIVE_API_KEY"}')
        if ('as', 'ws') in q and WSRX.match(u.path):
            kind, sym = WSRX.match(u.path).groups(); sym = urllib.parse.unquote(sym)
            try:
                ev, pages, more = ws_fetch(kind, sym, [(k, v) for k, v in q if k != 'as'])
            except urllib.error.HTTPError as e:
                b = e.read().replace(KEY.encode(), b'REDACTED')
                self._log(label, u.path, e.code, len(b), t0, {**md, 'ws': 0})
                return self._send(e.code, b, e.headers.get('Content-Type', 'application/json'))
            except Exception as e:
                self._log(label, u.path, 502, 0, t0, {**md, 'ws': 0})
                return self._send(502, json.dumps({'error': f'upstream: {type(e).__name__}'}).encode())
            body = json.dumps(ev, separators=(',', ':')).encode().replace(KEY.encode(), b'REDACTED')
            self._log(label, u.path, 200, len(body), t0, {**md, 'ws': len(ev), 'ws_pages': pages})
            return self._send(200, body, 'application/json', {'X-QF-Shape': 'stocks socket T|Q events', 'X-QF-WS-Pages': str(pages),
                                                              **({'X-QF-WS-Truncated': f'page cap {WS_MAX_PAGES}'} if more else {})})
        url = UPSTREAM + u.path + '?' + urllib.parse.urlencode(q + [('apiKey', KEY)])
        req = urllib.request.Request(url, method=self.command, headers={'User-Agent': 'massive-rest-proxy/1', 'Accept-Encoding': 'identity'})
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                status, ctype, body = r.status, r.headers.get('Content-Type', 'application/json'), r.read()
        except urllib.error.HTTPError as e:
            status, ctype, body = e.code, e.headers.get('Content-Type', 'application/json'), e.read()
        except Exception as e:
            self._log(label, u.path, 502, 0, t0, md)
            return self._send(502, json.dumps({'error': f'upstream: {type(e).__name__}'}).encode())
        if b'next_url' in body:
            for h in HOSTS:
                body = body.replace(h, PUBLIC.encode())
        if status == 200 and DAYBAR.match(u.path):
            try:
                body, moved = restamp_daybars(body)
                md = {**md, 'restamped': moved}
            except Exception as e:
                md = {**md, 'restamp_error': type(e).__name__}
        if status == 200 and body and u.path == split_dups.PATH:
            try:
                body, gone = split_dups.apply(body, q)
                md = {**md, 'split_dups': gone}
            except Exception as e:
                md = {**md, 'split_dups_error': type(e).__name__}
        body = body.replace(KEY.encode(), b'REDACTED')  # never echo the key, whatever upstream returns
        self._log(label, u.path, status, len(body), t0, md)
        self._send(status, body, ctype, {'X-QF-MD-Source': 'vendor'} if md['md'] == 'fallthrough' else None)

    do_HEAD = do_GET


class ReplayH(H):
    """The replay door's listener: /_replay/v0/... only. Every other path is 404, never forwarded upstream."""

    def _only(self):
        if urllib.parse.urlsplit(self.path).path.startswith('/_replay/v0/'):
            return self._replay(time.time())
        self._log('replay', urllib.parse.urlsplit(self.path).path, 404, 0, time.time(), {'code': 'not_replay'})
        self._send(404, b'{"refused": "not_a_replay_path"}')

    do_GET = do_HEAD = do_POST = do_DELETE = _only


class S(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 1024   # listen backlog; the stdlib default 5 overflowed under a burst of replay pods (quantum-lab 11-27: 120 connect timeouts, server4 TcpExtListenOverflows)


if __name__ == '__main__':
    print(f'rest_proxy on :{PORT} -> {UPSTREAM}, log {LOG}, key set: {bool(KEY)}', flush=True)
    split_dups.start()
    if REPLAY_PORT:
        threading.Thread(target=S(('0.0.0.0', REPLAY_PORT), ReplayH).serve_forever, daemon=True).start()
        print(f'replay door on :{REPLAY_PORT} (/_replay/v0 only)', flush=True)
    S(('0.0.0.0', PORT), H).serve_forever()
