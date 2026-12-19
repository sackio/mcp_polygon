"""A dead archive mount must not stop live calls (system 12-19 54f3d391). python3 test_archive_stall.py"""
import http.client, json, os, sys, threading, time, types
os.environ.update(REST_PROXY_REPLAY_SLOTS='3', REST_PROXY_REPLAY_LIMIT_S='0.6', REST_PROXY_LOG='/tmp/x.jsonl', REST_PROXY_REPLAY_PORT='0')
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import proxy as P
gone = threading.Event()
def handle(cmd, path, hdr, body):
    if 'hang' in path: gone.wait(30)
    if 'boom' in path: raise OSError(5, 'io')
    return (200, b'{"r":1}', {}), {'code': 'ok'}
P.REPLAY = types.SimpleNamespace(handle=handle)
live, rep = P.S(('127.0.0.1', 0), P.H), P.S(('127.0.0.1', 0), P.ReplayH)
for s in (live, rep): threading.Thread(target=s.serve_forever, daemon=True).start()
def get(s, path):
    c = http.client.HTTPConnection('127.0.0.1', s.server_address[1], timeout=10); c.request('GET', path); r = c.getresponse(); b = json.loads(r.read()); return r.status, b
assert get(rep, '/_replay/v0/ok') == (200, {'r': 1}); assert get(rep, '/_replay/v0/boom')[1]['refused'] == 'door_error'
res = []; T = [threading.Thread(target=lambda: res.append(get(rep, '/_replay/v0/hang'))) for _ in range(12)]; t0 = time.time()
[t.start() for t in T]; time.sleep(0.2); t1 = time.time(); assert get(live, '/healthz')[0] == 200 and time.time() - t1 < 0.2
[t.join() for t in T]; codes = sorted(b['refused'] for _, b in res); assert time.time() - t0 < 2 and all(s == 503 for s, _ in res)
assert codes == ['archive_busy'] * 9 + ['archive_timeout'] * 3, codes
assert sum(t.name == 'replay-read' for t in threading.enumerate()) == 3, 'stuck threads stay at SLOTS'
gone.set(); time.sleep(0.3); assert get(rep, '/_replay/v0/ok')[0] == 200, 'slots come back'
print('PASS')
