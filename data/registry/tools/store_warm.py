"""Warm store-data-0's read indexes after a restart, one store at a time (quantum-navigator 59ed9cb7, list quantum-data ef4a735c, plan:P20).
Per store: keyed point reads until the reply says "indexed": true. The first read builds an index that was not copied in
(store_index_copyin.py); the pod log then holds an {"index": <store>} line, so READY copied = indexed with no such line.
Prints one line per store and "ALL n READY" (exit 0), or what is missing (exit 1).
usage: store_warm.py [max seconds per store, default 600]     store_warm.py --check   (one read each: is the reply indexed?)"""
import json, subprocess, sys, time, urllib.error, urllib.request
URL = 'http://192.168.1.42:30791/req'
K = ['kubectl', '--kubeconfig=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml', '-n', 'quantum-feed']
S = [('ratios_pit_v1', 'ticker', 'AAPL'), ('mcap_daily_pit_v1', 'ticker', 'AAPL'), ('options_oi_underlying_v2', 'underlying', 'AAPL'),
     ('security_type_monthend_pit_v1', 'ticker', 'AAPL'), ('cik_ticker_monthend_pit_v1', 'ticker', 'AAPL'),
     ('fundamentals_asfiled_v1', 'cik', '0000320193'), ('alpaca_assets_daily', 'symbol', 'AAPL'), ('news_finbert_v1', 'ticker', 'AAPL'),
     ('split_factors_pit_v1', 'ticker', 'AAPL')]   # econ_release_calendar_v2_pit, macro_release_calendar_pit_v1 dropped 12-25: forward_schedule since stage-fwdcal, not indexable (massive 3314ed40)


def read(name, col, v):
    """-> (seconds, None if an index answered, else why not)"""
    b = {'store': name, 'keys': {col: [v]}, 'fields': None, 'as_of_ns': time.time_ns(), 'window': None, 'version': 'latest', 'mode': 'point'}
    t = time.time()
    try:
        r = urllib.request.urlopen(urllib.request.Request(URL, data=json.dumps(b).encode(), headers={'content-type': 'application/json'}), timeout=120)
        r.read(); m = json.loads(r.headers.get('X-QF-Meta') or '{}'); e = m.get('refused') or (None if m.get('indexed') else 'answered without an index')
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
        s, e = read(name, col, v); t = time.time()
        while e and not chk and time.time() - t < lim: time.sleep(3); s, e = read(name, col, v)
        j = json.loads((lines(name) or ['{}'])[-1]); mb += j.get('mb', 0); bad += [name] if e else []
        how = f"built in the pod: {j.get('mb')} MB in {j.get('build_s')} s" if 'mb' in j else j.get('skipped') or 'no build in the log'
        print('NOT READY' if e else 'READY', name, col, f'read {s} s,', e or how, flush=True)
    print(f'NOT READY: {bad}' if bad else f'ALL {len(S)} READY', f'{mb} MB built in the pod', f'{time.time()-t0:.0f} s'); sys.exit(bool(bad))
