#!/usr/bin/env python3
"""options_contracts_asof: Massive /v3/reference/options/contracts as of a date, one parquet per underlying (quantum-navigator 11-24 22:21;
alpaca replay classify). No corpus covers contract reference; this is the replay lane, filled miss-driven.
  out: data/refdata/options_contracts/as_of=<D>/underlying=<U>.parquet   (+ _provenance.json per as_of dir)
Request per underlying: ?underlying_ticker=<U>&as_of=<D>&limit=1000, every next_url followed, no other filter (calls+puts, all expiries/strikes).
Columns: REST result fields as returned, plus source='REST', tag='REST-ASOF-UNVERIFIED', pulled_at (UTC).
⚠️ REST-ASOF-UNVERIFIED: as_of is Massive's reconstruction today of the list on D, not a capture taken on D.
Idempotent: an existing underlying file is skipped unless --force. Runs on the LAN only (no Massive calls from AWS, Ben 11-24 a16).
Usage (repo root): options_contracts_asof.py --as-of 2026-10-01 AAPL SPY ... [--force]"""
import argparse, datetime as dt, json, os, re, time, urllib.request, urllib.error
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
ap = argparse.ArgumentParser(); ap.add_argument('--as-of', required=True); ap.add_argument('--force', action='store_true'); ap.add_argument('u', nargs='+')
a = ap.parse_args(); D = a.as_of; dt.date.fromisoformat(D)
od = R + f'data/refdata/options_contracts/as_of={D}/'; os.makedirs(od, exist_ok=True)
def get(u):
    for i in range(6):
        try: return json.load(urllib.request.urlopen(u, timeout=60))
        except urllib.error.HTTPError as e:
            if e.code in (400, 403, 404) or i == 5: raise RuntimeError(f'HTTP {e.code}') from None
        except Exception:
            if i == 5: raise
        time.sleep(5 * (i + 1))
prov = {}
pf = od + '_provenance.json'
if os.path.exists(pf): prov = json.load(open(pf))
for U in a.u:
    f = od + f'underlying={U}.parquet'
    if os.path.exists(f) and not a.force: print(U, 'exists, skipped', flush=True); continue
    at = dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'); rows = []; pages = 0
    u = f'https://api.massive.com/v3/reference/options/contracts?underlying_ticker={U}&as_of={D}&limit=1000&apiKey={K}'
    while u:
        o = get(u); rows += o.get('results') or []; pages += 1
        u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
    df = pd.DataFrame(rows)
    if 'additional_underlyings' in df: df['additional_underlyings'] = df.additional_underlyings.map(lambda x: json.dumps(x) if isinstance(x, list) else None)
    df['source'] = 'REST'; df['tag'] = 'REST-ASOF-UNVERIFIED'; df['pulled_at'] = at
    df.to_parquet(f + '.part', index=False); os.replace(f + '.part', f)
    prov[U] = {'request': f'/v3/reference/options/contracts?underlying_ticker={U}&as_of={D}&limit=1000 (all next_url)', 'rows': len(df), 'pages': pages, 'pulled_at': at}
    print(U, len(df), 'rows', pages, 'pages', flush=True)
json.dump({'source': 'REST', 'tag': 'REST-ASOF-UNVERIFIED', 'as_of': D, 'underlyings': prov}, open(pf + '.part', 'w'), indent=1); os.replace(pf + '.part', pf)
