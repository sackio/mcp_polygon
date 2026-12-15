#!/usr/bin/env python3
"""tick_size_halfcent_watch: is the amended Rule 612 $0.005 increment operating yet? (quantum-navigator 74b62ec3, plan:P20; feeds
tick_size_regime_v1, which adds half-penny rows only from an exchange designation file). Reads the previous session's NBBO from Massive
REST for a fixed panel of liquid, penny-spread names that the rule (TWAQS <= $0.015) would designate first, and counts quotes whose bid
or ask sits on a half cent. Exit 0 = none (regime not operating, nothing to do); exit 3 = half-cent quotes seen (fetch the exchanges'
designation files now); exit 2 = could not check (no data / API error), never read as "none".
Usage: tick_size_halfcent_watch.py [YYYY-MM-DD]   (last line 'HALFCENT ...')"""
import json, os, sys, urllib.request, datetime as dt
PANEL = ['F', 'BAC', 'SOFI', 'T', 'NIO', 'PFE', 'INTC', 'AAL']
ENVF = '/mnt/nas/data/code/forks/mcp_polygon/.env'   # the project .env that holds POLYGON_API_KEY (accounts ledger: massive API)
env = {k.replace('export ', '').strip(): v.strip().strip('"\'') for k, v in (l.split('=', 1) for l in open(ENVF) if '=' in l and not l.lstrip().startswith('#'))}
key = os.environ.get('POLYGON_API_KEY') or env.get('POLYGON_API_KEY')
if not key: print('HALFCENT COULD-NOT-CHECK no POLYGON_API_KEY'); sys.exit(2)
_d = dt.date.today() - dt.timedelta(days=1)
while _d.weekday() >= 5: _d -= dt.timedelta(days=1)   # the previous WEEKDAY: a weekend day has no session to check
day = sys.argv[1] if len(sys.argv) > 1 else _d.isoformat()
tot = half = seen = 0; per = {}
for t in PANEL:
    u = f'https://api.polygon.io/v3/quotes/{t}?timestamp.gte={day}T15:00:00Z&timestamp.lt={day}T20:00:00Z&limit=5000&order=asc'
    try:
        r = json.load(urllib.request.urlopen(urllib.request.Request(u, headers={'Authorization': f'Bearer {key}'}), timeout=60)).get('results', [])
    except Exception as e:
        per[t] = f'ERR {type(e).__name__}'; continue
    h = sum(1 for x in r for p in (x.get('bid_price'), x.get('ask_price')) if p is not None and round(p * 1000) % 10 == 5)
    per[t] = f'{h}/{len(r)}'; tot += len(r); half += h; seen += bool(r)
if seen < len(PANEL) // 2:
    print(f'HALFCENT COULD-NOT-CHECK day={day} tickers_with_data={seen}/{len(PANEL)} {per}'); sys.exit(2)
print(f'HALFCENT {"SEEN" if half else "NONE"} day={day} half_cent_quotes={half} of {tot} {per}'); sys.exit(3 if half else 0)
