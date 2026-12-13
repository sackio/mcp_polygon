#!/usr/bin/env python3
"""event:ipo -> api_ipos.listing_date (navigator 12-13 00:07Z yes, after stage-sup; Ben #quantum-navigator 23:52Z; plan:P20).
Alias only, no entry changes: serving-only gen, patched onto live."""

import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q, store_api as A
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))
ds = live['datasets']; al = dict(live.get('aliases') or {})
k, v = 'event:ipo', {'dataset': 'api_ipos', 'col': 'listing_date', 'event_col': 'listing_date', 'ticker_col': 'ticker'}
assert al[k]['dataset'] == 'ipo_events_v1' and A.REPLACED['ipo_events_v1'] == 'api_ipos'
assert all(c in A.FIELDS['api_ipos'] for c in ('listing_date', 'ticker'))
al[k] = v
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n')
print('gen', out['generation'][:12], 'still on superseded:', sorted(a for a, x in al.items() if x.get('dataset') in A.REPLACED))
