#!/usr/bin/env python3
"""stage-served (quantum-data 73e563ed): exclude.served = all on mcap_daily_pit_v1 and ratios_pit_v1. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); W = {'mcap_daily_pit_v1': 'daaf0a6917904d2637ee48e6833c1ece84d96f660514e90d66c49c943490776e', 'ratios_pit_v1': 'ec11f15fc051fb3d8379bfa0858a4fe9dcfd8f3b258ea3fd994d25b6f4b11875'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
for N, H in W.items():
    new = json.load(open(f'/mnt/store/zquantum/qf-data/staging/evening-1230/{N}.entry.json')); assert Q.entry_sha256(new) == H
    i, = [k for k, x in enumerate(ds) if x['name'] == N]; old = ds[i]
    for k in sorted(set(old) | set(new)):
        if old.get(k) != new.get(k): print(N, k, '\n  OLD', old.get(k), '\n  NEW', new.get(k))
    ds[i] = new
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{N}\t{H}\tchanged\n' for N, H in W.items()))
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
