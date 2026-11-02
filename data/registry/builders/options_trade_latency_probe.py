#!/usr/bin/env python3
"""One-off probe (thread-tradedesk-4, options T225): is this account entitled to live option TRADES over Massive REST and websocket, and what is the
print -> arrival latency? Picks the 3 most active near-dated contracts per root from the REST chain snapshot, then for --secs seconds:
  REST: polls /v3/trades/{contract}?order=desc every 2 s; latency = first-seen time - sip_timestamp (includes up to 2 s poll granularity)
  WS:   wss://socket.massive.com/options, subscribes T.<contract>; latency = receipt - t
Prints entitlement status per channel and p50/p90/p99 (seconds) per channel; last line 'OPTLAT ...'. usage: options_trade_latency_probe.py [--secs=300]"""
import sys, json, time, threading, requests, websocket, numpy as np

R = '/mnt/nas/data/code/forks/mcp_polygon/'
K = [l.split('=', 1)[1].strip().strip('"\'') for l in open(R + '.env') if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]
SECS = int(dict(a.lstrip('-').split('=') for a in sys.argv[1:] if '=' in a).get('secs', 300))
ROOTS = ['SPY', 'QQQ', 'AAPL']
S = requests.Session(); S.headers['Authorization'] = 'Bearer ' + K
B = 'https://api.massive.com'


def pick(root):
    r = S.get(f'{B}/v3/snapshot/options/{root}', params={'limit': 250}, timeout=60)
    if not r.ok: return r.status_code, []
    res = [x for x in r.json().get('results', []) if (x.get('day') or {}).get('volume')]
    res.sort(key=lambda x: -x['day']['volume'])
    return 200, [x['details']['ticker'] for x in res[:3]]


status, C = {}, []
for root in ROOTS:
    s, c = pick(root); status['snapshot_' + root] = s; C += c
print('contracts', C, status, flush=True)
lat = {'rest': [], 'ws': []}; seen = set(); ws_status = {'msgs': []}
end = time.time() + SECS


def ws_run():
    def on_msg(w, m):
        now = time.time()
        for e in json.loads(m):
            if e.get('ev') == 'status': ws_status['msgs'].append(e.get('status') + ':' + str(e.get('message'))[:80])
            elif e.get('ev') == 'T': lat['ws'].append(now - e['t'] / 1000)
        if now > end: w.close()
    def on_open(w):
        w.send(json.dumps({'action': 'auth', 'params': K}))
        w.send(json.dumps({'action': 'subscribe', 'params': ','.join('T.' + c for c in C)}))
    websocket.WebSocketApp('wss://socket.massive.com/options', on_open=on_open, on_message=on_msg).run_forever(ping_interval=20)


t = threading.Thread(target=ws_run, daemon=True); t.start()
rest_codes, polled = {}, set()
while time.time() < end and C:
    for c in C:
        r = S.get(f'{B}/v3/trades/{c}', params={'order': 'desc', 'limit': 50}, timeout=30); now = time.time()
        rest_codes[r.status_code] = rest_codes.get(r.status_code, 0) + 1
        if not r.ok: continue
        first = c not in polled; polled.add(c)
        for x in r.json().get('results', []):
            k = (c, x.get('sip_timestamp'), x.get('sequence_number'))
            if k in seen: continue
            seen.add(k)
            if not first: lat['rest'].append(now - x['sip_timestamp'] / 1e9)
    time.sleep(2)
t.join(timeout=30)


def q(v): return 'n=%d p50=%.2f p90=%.2f p99=%.2f' % (len(v), *np.percentile(v, [50, 90, 99])) if len(v) else 'n=0'


# first REST page per contract is history, not arrivals: only trades first seen on later polls are counted
print('ws_status', ws_status['msgs'][:6]); print('rest_http', rest_codes)
print('OPTLAT rest', q(lat['rest']), '| ws', q(lat['ws']), flush=True)
