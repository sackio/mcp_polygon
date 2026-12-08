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
"""
import datetime, http.server, json, os, re, socketserver, sys, time, urllib.error, urllib.parse, urllib.request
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
        try:
            (status, out, h), info = REPLAY.handle(self.command, u.path, hdr, body)
        except Exception as e:   # the door fails closed: an internal error is a refusal, never a forwarded call
            status, out, h, info = 500, json.dumps({'refused': 'door_error', 'message': type(e).__name__}).encode(), {}, {'code': 'door_error'}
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
        if MD and (alpaca or self.headers.get('X-QF-MD', '').strip() == '1'):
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
    if REPLAY_PORT:
        import threading
        threading.Thread(target=S(('0.0.0.0', REPLAY_PORT), ReplayH).serve_forever, daemon=True).start()
        print(f'replay door on :{REPLAY_PORT} (/_replay/v0 only)', flush=True)
    S(('0.0.0.0', PORT), H).serve_forever()
