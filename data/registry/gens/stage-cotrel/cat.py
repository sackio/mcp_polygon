#!/usr/bin/env python3
"""cat.py cot|floors [--go]: copy the registry's avail_floor into meta.json/external.json AND catalog.json, for visible.py.
cot = cftc_cot_disagg, cftc_cot_legacy, cftc_cot_tff (after the patched visible.py is live); floors = ticker_identity_runs_v1, ticker_details_snapshot_v2
(plain per-value floors, any time after run d). Run under flock /tmp/wdcat.lock. Without --go only prints. plan:P20"""
import json, os, sys
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)) + '/'
N = {'cot': ('cftc_cot_disagg', 'cftc_cot_legacy', 'cftc_cot_tff'), 'floors': ('ticker_identity_runs_v1', 'ticker_details_snapshot_v2')}[sys.argv[1]]
src = f'{G}/registry_v0.json' if sys.argv[1] == 'cot' else R + 'registry_v0.json'
fl = {d['name']: d['stamping']['avail_floor'] for d in json.load(open(src))['datasets'] if d['name'] in N}; assert set(fl) == set(N)
m = json.load(open(R + 'meta.json')); x = json.load(open(R + 'external.json')); c = json.load(open(R + 'catalog.json'))
for n in N:
    hit = [k for k, e in [('meta', m.get(n))] + [('external', e) for e in x if e['name'] == n] + [('catalog', e) for e in c['datasets'] if e['name'] == n] if e is not None and (e.update(avail_floor=fl[n]) or True)]
    assert 'catalog' in hit and len(hit) >= 2, (n, hit); print(n, hit)
if '--go' in sys.argv:
    for p, d, kw in ((R + 'meta.json', m, dict(ensure_ascii=False)), (R + 'external.json', x, dict(ensure_ascii=False)), (R + 'catalog.json', c, dict(ensure_ascii=True))):
        open(p + '.cot', 'w').write(json.dumps(d, indent=1, **kw)); json.load(open(p + '.cot')); os.replace(p + '.cot', p)
    print('written')
