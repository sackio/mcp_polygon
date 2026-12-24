"""Warm store-data-0's read indexes after a restart, one store at a time (quantum-navigator 59ed9cb7, list quantum-data ef4a735c, plan:P20).
Per store: one keyed point read (any value on the key column starts the build), then wait for the pod log's {"index": <store>} line.
A second read must then be answered. Prints one line per store and "ALL n READY" (exit 0), or what is missing (exit 1).
usage: store_warm.py [max seconds per store, default 600]     store_warm.py --check   (reads only, no log wait: door answer and time)"""
import json, subprocess, sys, time, urllib.error, urllib.request
URL = 'http://192.168.1.42:30791/req'
K = ['kubectl', '--kubeconfig=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml', '-n', 'quantum-feed']
S = [('ratios_pit_v1', 'ticker', 'AAPL'), ('mcap_daily_pit_v1', 'ticker', 'AAPL'), ('options_oi_underlying_v2', 'underlying', 'AAPL'),
     ('security_type_monthend_pit_v1', 'ticker', 'AAPL'), ('cik_ticker_monthend_pit_v1', 'ticker', 'AAPL'),
     ('fundamentals_asfiled_v1', 'cik', '0000320193'), ('alpaca_assets_daily', 'symbol', 'AAPL'), ('news_finbert_v1', 'ticker', 'AAPL'),
     ('split_factors_pit_v1', 'ticker', 'AAPL'), ('econ_release_calendar_v2_pit', 'event', 'CPI'), ('macro_release_calendar_pit_v1', 'release', 'CPI')]


def read(name, col, v):
    """-> (seconds, None or the refusal)"""
    b = {'store': name, 'keys': {col: [v]}, 'fields': None, 'as_of_ns': time.time_ns(), 'window': None, 'version': 'latest', 'mode': 'point'}
    t = time.time()
    try:
        r = urllib.request.urlopen(urllib.request.Request(URL, data=json.dumps(b).encode(), headers={'content-type': 'application/json'}), timeout=120)
        r.read(); m = json.loads(r.headers.get('X-QF-Meta') or '{}'); e = m.get('refused')
    except urllib.error.HTTPError as x: e = f'{x.code} {x.read()[:200]}'
    except Exception as x: e = f'{type(x).__name__}: {x}'   # noqa: BLE001 -- reported, and the store counts as not ready
    return round(time.time() - t, 2), e


def lines(name):
    """The pod's index lines for this store since the container started."""
    p = subprocess.run(K + ['logs', 'store-data-0', '--tail=-1'], capture_output=True, text=True, timeout=60)
    return [x for x in p.stdout.splitlines() if x.startswith('{"index": "%s"' % name)]


if __name__ == '__main__':
    chk = '--check' in sys.argv; lim = 600 if chk or len(sys.argv) < 2 else int(sys.argv[1]); bad = []; mb = 0; t0 = time.time()
    for name, col, v in S:
        s, e = read(name, col, v)
        if chk: print(name, col, s, 's', e or 'answered', flush=True); bad += [name] if e else []; continue
        t = time.time(); got = lines(name)
        while not got and time.time() - t < lim: time.sleep(3); got = lines(name)
        j = json.loads(got[-1]) if got else {}
        s2, e2 = read(name, col, v); ok = 'mb' in j and not e2; mb += j.get('mb', 0); bad += [] if ok else [name]
        print('READY' if ok else 'NOT READY', name, col, f"{j.get('mb')} MB, built in {j.get('build_s')} s, read now {s2} s", e2 or j.get('skipped') or ('' if got else 'no index line in the log'), flush=True)
    print(f'NOT READY: {bad}' if bad else f'ALL {len(S)} READY', '' if chk else f'{mb} MB', f'{time.time()-t0:.0f} s'); sys.exit(bool(bad))
