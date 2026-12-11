#!/usr/bin/env python3
"""massive_rest_option_contracts planted_future.key gains as_of (key is ticker + as_of since gen 555a9e658b27; a ticker-only plant row
got a NULL as_of and the store build refused: quantum-data qd-asof-ocb-1211c, plan:P20). as_of is a string column: '2099-01-01'."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
e = next(d for d in ds if d['name'] == 'massive_rest_option_contracts')
e['planted_future'] = dict(e.get('planted_future') or {}, key={'ticker': 'O:SPY991231C00600000', 'as_of': '2099-01-01'})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())
