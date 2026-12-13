#!/usr/bin/env python3
"""options_contracts_probe: the weekly revision probe on the option-contracts replay lane (massive/p0bn; quantum-reviewer@3875c98 condition 2).
For each lag in 7 and 28 days: take the newest on-D capture _captures/as_of=<D>/ with D <= today - lag, re-pull the vendor list
?as_of=D now (every page, no filter), and compare per contract ticker on the fields the door serves. Any NEW, GONE or CHANGED
contract (condition 3) writes data/refdata/options_contracts/_fallback_hold.json (the door then refuses the MODELLED re-pull
fallback until quantum-reviewer rules; massive removes the file) and exits 1, which run_quiet routes to massive.
A capture covering only some underlyings is compared on those underlyings only.
Receipt per lag: data/refdata/options_contracts/_probes/<today>_lag<N>.json. Runs on the LAN only (Ben 11-24 a16).
Usage (repo root): options_contracts_probe.py [--lags 7,28]"""
import argparse, datetime as dt, glob, json, os, re, time, urllib.request, urllib.error
from zoneinfo import ZoneInfo
import pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/'
O = R + 'data/refdata/options_contracts/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
F = ['underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract', 'primary_exchange', 'cfi']
ap = argparse.ArgumentParser(); ap.add_argument('--lags', default='7,28'); a = ap.parse_args()
today = dt.datetime.now(ZoneInfo('America/New_York')).date()
def get(u):
    for i in range(6):
        try: return json.load(urllib.request.urlopen(u, timeout=60))
        except urllib.error.HTTPError as e:
            if e.code in (400, 403, 404) or i == 5: raise RuntimeError(f'HTTP {e.code}') from None
        except Exception:
            if i == 5: raise
        time.sleep(5 * (i + 1))
def norm(v):
    if v is None or (isinstance(v, float) and v != v): return ''
    if isinstance(v, float) and v.is_integer(): return str(int(v))
    return str(v)
def sig(r, fs): return hash(tuple(norm(r.get(f)) for f in fs))
def pull(D, U, cap, us, out):
    """Stream the vendor list page by page into out (counts + examples); never hold the whole list (2.1M contracts OOMed 3Gi, 12-13)."""
    u = f'https://api.massive.com/v3/reference/options/contracts?as_of={D}&limit=1000' + (f'&underlying_ticker={U}' if U else '') + f'&apiKey={K}'
    while u:
        o = get(u)
        for r in o.get('results') or ():
            t = r.get('ticker')
            if r.get('underlying_ticker') not in us or t in out['seen']: continue
            out['seen'].add(t); h = cap.get(t)
            if h is None: out['new'].append(t)
            elif h[0] != sig(r, h[1]): out['changed'].append(t)
        u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
os.makedirs(O + '_probes', exist_ok=True); bad = []
caps = sorted(dt.date.fromisoformat(p.split('as_of=')[1]) for p in glob.glob(O + '_captures/as_of=*'))
for lag in [int(x) for x in a.lags.split(',')]:
    c = [d for d in caps if d <= today - dt.timedelta(days=lag)]
    rec = {'probe': 'option_contracts revision', 'ruling': 'quantum-reviewer@3875c98', 'lag_days': lag, 'run': dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}
    if not c:
        rec['result'] = f'no on-D capture at least {lag} d old yet (first capture {caps[0] if caps else None})'
    else:
        D = c[-1]; files = sorted(glob.glob(O + f'_captures/as_of={D}/underlying=*.parquet'))
        cap = {}
        for f in files:
            fs = tuple(x for x in F if x in pq.read_schema(f).names)  # older captures lack some fields: compare only what was captured
            cols = pq.read_table(f, columns=['ticker'] + list(fs)).to_pydict()
            for i, t in enumerate(cols['ticker']):
                if t not in cap: cap[t] = (hash(tuple(norm(cols[x][i]) for x in fs)), fs)
        us = {u for f in files for u in pq.read_table(f, columns=['underlying_ticker']).column(0).unique().to_pylist()}
        out = {'seen': set(), 'new': [], 'changed': []}
        if len(files) > 50: pull(D, None, cap, us, out)
        else:
            for U in sorted(us): pull(D, U, cap, us, out)
        new = sorted(out['new']); ch = sorted(out['changed']); gone = sorted(set(cap) - out['seen'])
        rec.update({'as_of': str(D), 'underlyings': len(us), 'captured': len(cap), 'repulled': len(out['seen']), 'new': len(new), 'gone': len(gone), 'changed': len(ch),
                    'examples': {'new': new[:20], 'gone': gone[:20], 'changed': ch[:20]}})
        rec['result'] = 'clean' if not (new or gone or ch) else 'REVISION: fallback on hold'
        if new or gone or ch: bad.append(rec)
        del cap, out
    json.dump(rec, open(O + f'_probes/{today}_lag{lag}.json', 'w'), indent=1)
    print(json.dumps({k: v for k, v in rec.items() if k != 'examples'}), flush=True)
if bad and os.path.exists(O + '_fallback_hold.json'):
    print('REVISION measured; hold already in place (quantum-reviewer@3bc5964: fallback refused for every day, probe is a measurement)', flush=True)
elif bad:
    json.dump({'set': dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'), 'by': 'options_contracts_probe', 'findings': bad}, open(O + '_fallback_hold.json', 'w'), indent=1)
    raise SystemExit('REVISION found: _fallback_hold.json written; MODELLED fallback refused until quantum-reviewer rules')
