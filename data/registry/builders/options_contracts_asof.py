#!/usr/bin/env python3
"""options_contracts_asof: Massive /v3/reference/options/contracts as of a date, one parquet per underlying (quantum-navigator 11-24 22:21;
alpaca replay classify). No corpus covers contract reference; this is the replay lane, filled miss-driven.
  out: data/refdata/options_contracts/as_of=<D>/underlying=<U>.parquet   (+ _provenance.json per as_of dir)
Request per underlying: ?underlying_ticker=<U>&as_of=<D>&limit=1000, every next_url followed, no other filter (calls+puts, all expiries/strikes).
Columns: REST result fields as returned, plus source='REST', tag='REST-ASOF-UNVERIFIED', pulled_at (UTC).
⚠️ REST-ASOF-UNVERIFIED: as_of is Massive's reconstruction today of the list on D, not a capture taken on D.
Idempotent: an existing underlying file is skipped unless --force. Runs on the LAN only (no Massive calls from AWS, Ben 11-24 a16).
Usage (repo root): options_contracts_asof.py --as-of 2026-10-01 AAPL SPY ... [--force]
ON-D CAPTURE (massive/p0bn, quantum-reviewer@3875c98): options_contracts_asof.py --capture [U ...]
  D = today's ET date (refused otherwise); writes _captures/as_of=<D>/ instead of as_of=<D>/. With no U (either mode) it pages the WHOLE
  list once (?as_of=D, no underlying filter) and writes one file per underlying_ticker. This is what the replay door serves
  first; the as_of=<D>/ re-pulls are its MODELLED fallback. Daily CronJob massive-option-contracts-capture."""
import argparse, datetime as dt, json, os, re, time, urllib.request, urllib.error
import pandas as pd
R = '/mnt/nas/data/code/forks/mcp_polygon/'
env = open(R + '.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
ap = argparse.ArgumentParser(); ap.add_argument('--as-of'); ap.add_argument('--force', action='store_true'); ap.add_argument('--capture', action='store_true'); ap.add_argument('u', nargs='*')
a = ap.parse_args()
from zoneinfo import ZoneInfo
TODAY = dt.datetime.now(ZoneInfo('America/New_York')).date().isoformat()
if a.capture:
    if a.as_of and a.as_of != TODAY: ap.error(f'--capture is taken on D only: --as-of must be today ({TODAY})')
    D = TODAY
else:
    if not a.as_of: ap.error('--as-of D (or --capture)')
    D = a.as_of
dt.date.fromisoformat(D)
od = R + (f'data/refdata/options_contracts/_captures/as_of={D}/' if a.capture else f'data/refdata/options_contracts/as_of={D}/'); os.makedirs(od, exist_ok=True)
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
def save(U, rows, pages, at):
    df = pd.DataFrame(rows)
    if 'additional_underlyings' in df: df['additional_underlyings'] = df.additional_underlyings.map(lambda x: json.dumps(x) if isinstance(x, list) else None)
    df['source'] = 'REST'; df['tag'] = 'REST-ASOF-CAPTURE-ON-D' if a.capture else 'REST-ASOF-UNVERIFIED'; df['pulled_at'] = at
    f = od + f'underlying={U}.parquet'
    df.to_parquet(f + '.part', index=False); os.replace(f + '.part', f)
    prov[U] = {'request': f'/v3/reference/options/contracts?underlying_ticker={U}&as_of={D}&limit=1000 (all next_url)' if pages else f'/v3/reference/options/contracts?as_of={D}&limit=1000 (whole list, split by underlying_ticker)', 'rows': len(df), 'pages': pages, 'pulled_at': at}
if not a.u:   # whole list, split by underlying
    at = dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'); parts = []; pages = 0   # one DataFrame per page: ~1.5M rows as dicts would not fit 2Gi
    u = f'https://api.massive.com/v3/reference/options/contracts?as_of={D}&limit=1000&apiKey={K}'
    while u:
        o = get(u); pages += 1
        if o.get('results'): parts.append(pd.DataFrame(o['results']))
        u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
    df = pd.concat(parts, ignore_index=True); del parts
    n = 0
    for U, g in df.groupby('underlying_ticker', sort=False):
        if U and re.fullmatch(r'[A-Z0-9.]+', U):
            save(U, g.drop(columns=[c for c in g if g[c].isna().all()]).to_dict('records'), 0, at); n += 1
    print('capture', D, len(df), 'rows', pages, 'pages', n, 'underlyings', flush=True)
for U in a.u:
    f = od + f'underlying={U}.parquet'
    if os.path.exists(f) and not a.force: print(U, 'exists, skipped', flush=True); continue
    at = dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'); rows = []; pages = 0
    u = f'https://api.massive.com/v3/reference/options/contracts?underlying_ticker={U}&as_of={D}&limit=1000&apiKey={K}'
    while u:
        o = get(u); rows += o.get('results') or []; pages += 1
        u = o.get('next_url'); u = u + '&apiKey=' + K if u else None
    save(U, rows, pages, at)
    print(U, len(rows), 'rows', pages, 'pages', flush=True)
json.dump({'source': 'REST', 'tag': 'REST-ASOF-CAPTURE-ON-D' if a.capture else 'REST-ASOF-UNVERIFIED', 'as_of': D, 'underlyings': prov}, open(pf + '.part', 'w'), indent=1); os.replace(pf + '.part', pf)
