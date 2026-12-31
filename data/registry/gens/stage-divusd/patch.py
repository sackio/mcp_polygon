#!/usr/bin/env python3
"""stage-divusd (quantum-data 3938a9a9): total_returns_daily_v1 + ratios_pit_v1 get columns naming a foreign dividend payment. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); W = 'dce2d05055355e45231228be459973f0f3db59ff47fd06153dee99d26edd5705'
new = {x['name']: x for x in json.load(open('/mnt/store/zquantum/qf-data/staging/divusd-1231/proposed.json'))['datasets']}
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']; rows = []
for i, x in enumerate(ds):
    if x['name'] in ('total_returns_daily_v1', 'ratios_pit_v1'): ds[i] = new[x['name']]; rows.append((x['name'], Q.entry_sha256(ds[i])))
assert len(rows) == 2
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
assert out['generation'] == W, out['generation']
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{a}\t{b}\tchanged\n' for a, b in rows))
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
