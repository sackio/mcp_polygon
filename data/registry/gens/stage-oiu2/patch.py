#!/usr/bin/env python3
"""stage-oiu2: re-key the stage-oiu aliases to the as-of convention the engine resolves (asof:K:N, sevo.rs:1429):
options:open_interest_underlying -> asof:OPTIONS:open_interest_underlying, options:call_open_interest -> asof:OPTIONS:call_open_interest,
options:put_open_interest -> asof:OPTIONS:put_open_interest (old names dropped: published 16:4xZ today, no reader). Serving-only.
quantum-navigator ASSIGN 12-18 16:37Z. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for n in ('open_interest_underlying', 'call_open_interest', 'put_open_interest'):
    k = f'asof:OPTIONS:{n}'; assert k not in al; al[k] = al.pop(f'options:{n}')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
