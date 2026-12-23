"""/v3/reference/splits on the live door returns one row per real split (quantum-data 953d973b). A stub vendor returns the rows Massive
returned on 2026-12-23; the real proxy handler serves them. Run: python3 rest_proxy/tests/test_split_dups.py (no network)."""
import http.server, json, os, sys, threading, urllib.request
sys.path.insert(0, os.environ.get('PROXY_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
row = lambda t, d, a, b, i: {'execution_date': d, 'id': i, 'split_from': a, 'split_to': b, 'ticker': t}
V = {'AINC': [row('AINC', '2024-07-29', 10000, 1, 'E8'), row('AINC', '2024-07-29', 1, 10000, 'E4')],
     'VGR': [row('VGR', '2011-09-16', 20, 21, 'P5'), row('VGR', '2011-09-16', 1, 1.05, 'E9'), row('VGR', '2012-09-26', 20, 21, 'P6')],
     'SLG': [row('SLG', '2022-01-24', 1.0306, 1, 'E7'), row('SLG', '2020-12-14', 1, 1.0279, 'Ec'), row('SLG', '2020-12-14', 1, 1.0343, 'E3')],
     'TSM': [row('TSM', '2009-07-15', 1, 1.0019999, 'T1'), row('TSM', '2009-07-15', 1, 1.0029998, 'T2')],
     'NVDA': [row('NVDA', '2024-06-10', 1, 10, 'N1')]}
V['SLGLATE'] = [dict(V['SLG'][2])]          # the vendor withdrew the first-seen row: the later one is served
V['PAGE'] = [dict(V['SLG'][2])]             # the pair is cut by the page boundary (next_url)


class Vendor(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        t = self.path.split('ticker=')[1].split('&')[0]; b = {'results': V[t], 'status': 'OK', 'request_id': 'x'}
        if t == 'PAGE': b['next_url'] = 'https://api.polygon.io/v3/reference/splits?cursor=abc'
        b = json.dumps(b).encode(); self.send_response(200); self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)


def up(h):
    s = http.server.ThreadingHTTPServer(('127.0.0.1', 0), h); threading.Thread(target=s.serve_forever, daemon=True).start(); return s.server_port


os.environ.update(REST_PROXY_UPSTREAM=f'http://127.0.0.1:{up(Vendor)}', MASSIVE_API_KEY='test-key', REST_PROXY_LOG='/dev/null', REST_PROXY_MD='')
os.environ.pop('QF_REPLAY_SERVE', None)
import proxy
try:
    import split_dups
    split_dups._ST.update(loaded=True, seen={'Ec': 1, 'E3': 1, 'E7': 1, 'P5': 1, 'E9': 1, 'T1': 2, 'T2': 1},   # TSM: capture times differ
                          first={('SLG', '2020-12-14'): 1.0279, ('TSM', '2009-07-15'): 1.0019999},
                          cur={('SLG', '2020-12-14'): V['SLG'][1:]})
    split_dups._READY.set()
except ImportError:
    pass   # the door before 12-23
P = up(proxy.H)
def got(t):
    with urllib.request.urlopen(f'http://127.0.0.1:{P}/v3/reference/splits?ticker={t}&limit=50', timeout=10) as r: b = json.loads(r.read())
    return [x['id'] for x in b['results']], b
checks = [('AINC: one ratio below 1 and one above: both rows', got('AINC')[0] == ['E8', 'E4']),
          ('VGR: same ratio twice: one row; its other split kept', len(got('VGR')[0]) == 2 and 'P6' in got('VGR')[0]),
          ('SLG: same capture time: the ratio split_factors_pit_v1 recorded first', got('SLG')[0] == ['E7', 'Ec']),
          ('TSM: different capture times: the first-seen row', got('TSM')[0] == ['T2']),
          ('SLG: first-seen row withdrawn: the later row', got('SLGLATE')[0] == ['E3']),
          ('SLG: pair cut by a page boundary: the repeat is dropped, next_url kept', got('PAGE')[0] == [] and 'next_url' in got('PAGE')[1]),
          ('SLG: the row chosen on a capture-time tie is marked, its other split is not', [x.get('split_choice') for x in got('SLG')[1]['results']] == [None, 'recorded_first']),
          ('TSM, VGR: no tie between ratios: no mark', not any('split_choice' in x for t in ('TSM', 'VGR', 'AINC') for x in got(t)[1]['results'])),
          ('NVDA: a single split is untouched', got('NVDA')[0] == ['N1'])]
for n, ok in checks: print('PASS' if ok else 'FAIL', n)
sys.exit(0 if all(o for _, o in checks) else 1)
