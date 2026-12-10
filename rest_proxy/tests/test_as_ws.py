"""as=ws on the live door (/v3/trades|quotes/<T>?as=ws -> stocks socket T|Q events; quantum-navigator ASSIGN 12-10 09:51Z, plan:P20).
Ground truth: quantum-engine's wire capture (/mnt/nas/data/quantum/capture/wire-keep/2026-12-02/09.parquet, msgpack frames from the
live T.* / Q.* socket). For the first 3 two-sided TSLA quotes and first 3 AAPL trades of that hour, the as=ws answer for the
millisecond window must hold an event with the same q whose socket fields equal the wire's. Also: every page is followed
(limit=2 gives the same events as limit=50000), and the default (no as=) answer is the vendor JSON, unchanged.
Run: PROXY=http://host:port python3 rest_proxy/tests/test_as_ws.py"""
import json, os, sys, urllib.request
import msgpack, pyarrow.parquet as pq
P = os.environ['PROXY'].rstrip('/')
get = lambda path: json.load(urllib.request.urlopen(P + path, timeout=60))
W = pq.read_table('/mnt/nas/data/quantum/capture/wire-keep/2026-12-02/09.parquet').to_pylist()
checks, seen = [], {'quote': 0, 'trade': 0}
for r in W:
    k = 'quote' if '.quote.' in r['subject'] else 'trade' if '.trade.' in r['subject'] else None
    if not k or seen[k] >= 3: continue
    d = msgpack.unpackb(r['payload'])
    if k == 'quote' and not d.get('ask_price'): continue
    seen[k] += 1; ts = d['timestamp_ns']; sym = d['symbol']
    ev = get(f'/v3/{k}s/{sym}?as=ws&timestamp.gte={ts}&timestamp.lt={ts + 10**6}&limit=50000')
    m = [e for e in ev if e.get('q') == d['sequence_number']]
    e = m[0] if m else {}
    if k == 'quote':
        want = {'ev': 'Q', 'sym': sym, 'bp': d['bid_price'], 'ap': d['ask_price'], 'bs': d['bid_size'], 'as': d['ask_size'],
                'bx': d['bid_exchange'], 'ax': d['ask_exchange'], 't': ts // 10**6}
    else:
        want = {'ev': 'T', 'sym': sym, 'p': d['price'], 's': d['size'], 'c': d['conditions'], 'x': d['exchange'], 't': ts // 10**6}
    bad = {f: (e.get(f), v) for f, v in want.items() if e.get(f) != v}
    checks.append((f'{k} {sym} q={d["sequence_number"]}: socket fields equal the wire', bool(m) and not bad, bad))
    if all(v >= 3 for v in seen.values()): break
q = '/v3/trades/AAPL?timestamp.gte=1796202000000000000&timestamp.lt=1796202001000000000'
a, b = get(q + '&as=ws&limit=2'), get(q + '&as=ws&limit=50000')
checks.append(('paging: limit=2 follows every next_url (same q set as one page)', [e['q'] for e in a] == [e['q'] for e in b] and len(a) > 2, (len(a), len(b))))
raw = get(q + '&limit=5')
checks.append(('default answer is the vendor JSON (results[] rows, sequence_number)', isinstance(raw, dict) and 'sequence_number' in raw['results'][0], None))
checks.append(('events sorted by q', [e['q'] for e in b] == sorted(e['q'] for e in b), None))
for n, ok, why in checks:
    print('PASS' if ok else 'FAIL', n, '' if ok else why)
sys.exit(0 if all(ok for _, ok, _ in checks) else 1)
