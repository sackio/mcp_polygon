#!/usr/bin/env python3
"""source serving field on every entry (thread-quantum-navigator-1 + massive 12-10, p0nd; schema quantum-feed@d58ccc076, plan:P20).
source = {endpoint, lane, class}, derived mechanically from what each entry already states (provenance.producer, description,
rest_endpoints.json). Serving-only: source is in SERVING_FIELDS, so no entry hash moves. Patched onto the live gen.
  endpoint: vendor REST/flatfile path or URL the data comes from (rest_endpoints.json dataset rows first, else the first
            /vN/... path or http(s) URL named in provenance.producer), else null.
  lane:     corpus lane named in producer/description (us_stocks_sip/day_aggs_v1, ...), else null.
  class:    vendor_rest | vendor_flatfile | third_party (fact, not Massive) | desk_capture (snapshot of a desk-written file)
            | derived (computed / model / derived_asof)."""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
EP = {}
for row in json.load(open(f'{R}/rest_endpoints.json')):
    for n in ((row.get('asof') or {}).get('datasets') or []): EP.setdefault(n, row['path'])
LANE = re.compile(r'\b((?:us_stocks_sip|us_options_opra|us_indices|global_crypto|global_forex)/[a-z_]+_v\d)\b')
PATH = re.compile(r'(?<![\w.])(/(?:v\d+[a-z]?|vX|benzinga|tmx|fed|futures|stocks)/[A-Za-z0-9_{}./:-]*[A-Za-z0-9_}])')
URL = re.compile(r'https?://[^\s,;)"\']+')
MASSIVE = re.compile(r'massive|polygon|Massive REST|rest_proxy', re.I)
VENDOR = re.compile(r'Massive (REST|Benzinga|financials|SIP)|Massive/Benzinga|api\.(massive|polygon)\.')   # Massive the vendor, not 'massive builders/' (this seat)
OPRA = re.compile(r'OPRA day_aggs_v1')
def src(d):
    p = d.get('provenance') or {}; prod = p.get('producer') or ''; kind = p.get('kind'); txt = prod + ' ' + (d.get('description') or '')
    ep = EP.get(d['name'])
    if not ep:
        m = PATH.search(prod) or URL.search(prod); ep = m.group(1) if m and m.re is PATH else (m.group(0) if m else None)
    m = LANE.search(txt); lane = m.group(1) if m else ('us_options_opra/day_aggs_v1' if OPRA.search(txt) else None)
    if not lane and re.search(r'Massive SIP (quotes|trades)', prod): lane = 'us_stocks_sip/' + re.search(r'Massive SIP (quotes|trades)', prod).group(1) + '_v1'
    if prod.startswith('snapshot_inplace.py capture'): cl = 'desk_capture'
    elif d['name'].startswith('massive_rest_'): cl = 'vendor_rest'   # served on the REST door, whatever builds it
    elif kind in ('computed', 'model', 'derived_asof'): cl = 'derived'
    elif lane and not (ep and PATH.match(ep or '')): cl = 'vendor_flatfile'
    elif ep and (MASSIVE.search(prod) or d['name'].startswith('massive_rest_') or ep.startswith('/')): cl = 'vendor_rest'
    elif lane: cl = 'vendor_flatfile'
    elif VENDOR.search(prod) or d['name'].startswith('massive_rest_'): cl = 'vendor_flatfile' if 'flatfile' in prod else 'vendor_rest'
    else: cl = 'third_party'
    return {'endpoint': ep, 'lane': lane, 'class': cl}
ds = [dict(x, source=src(x)) for x in live['datasets']]; al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
import collections
print('gen', out['generation'][:12], 'entries', len(ds), collections.Counter(x['source']['class'] for x in ds), 'endpoint', sum(bool(x['source']['endpoint']) for x in ds), 'lane', sum(bool(x['source']['lane']) for x in ds))
print('moved', sum(1 for _ in open(f'{G}/entries_to_sign.tsv')) - 1)
