#!/usr/bin/env python3
"""stage-captcol: name the capture column of five stores, so no row is served before we held it (quantum-data 133abeec, plan:P20). REGISTRY env = registry dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
CAP = {'iborrowdesk_daily_v1': 'first_seen_at', 'crypto_perp_funding_history_v2': 'captured_at', 'ticker_events_pit_v1': 'first_seen_utc',
       'exchange_listing_notices_v2': 'captured_at', 'massive_rest_option_contracts': 'pulled_at'}
for d in ds:
    c = CAP.get(d['name'])
    if c:
        assert c in d['schema'] and 'captured_col' not in d['stamping']
        d['stamping']['captured_col'] = c
        if d['name'] == 'exchange_listing_notices_v2':   # first store build 2026-12-12 21:39 ET; earlier rows keep their rule stamp
            assert 'from' not in d['revisions']; d['revisions']['from'] = '2026-12-13'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
