#!/usr/bin/env python3
"""stage-fees4 (quantum-data f43afb69): replaces broker_fee_schedule_v1. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'broker_fee_schedule_v1'; H = '92d739d2601481db54cb25f90694922a5e18c68c26f204adf7aae8f173d0052a'
new = json.load(open(f'/mnt/store/zquantum/qf-data/staging/fees4-1230/{N}.entry.json')); assert Q.entry_sha256(new) == H
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
i, = [k for k, x in enumerate(ds) if x['name'] == N]; old = ds[i]
for k in sorted(set(old) | set(new)):
    if old.get(k) != new.get(k): print(k, '\n  OLD', old.get(k), '\n  NEW', new.get(k))
ds[i] = new
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{H}\tchanged\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
