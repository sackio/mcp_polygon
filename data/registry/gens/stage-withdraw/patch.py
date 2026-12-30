#!/usr/bin/env python3
"""stage-withdraw (quantum-data 1c753884): benzinga_earnings_full and benzinga_earnings_vintages_v1 gain an exclude block. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); S = '/mnt/store/zquantum/qf-data/staging/withdraw2-1230'
WANT = {'benzinga_earnings_full': '61d7566e813bc41f', 'benzinga_earnings_vintages_v1': 'd7f103e700428a46'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
rows = []
for n, h in WANT.items():
    i = next(i for i, x in enumerate(ds) if x['name'] == n)
    d = json.load(open(f'{S}/{n}.entry.json')); s = Q.entry_sha256(d); assert s.startswith(h), (n, s)
    assert 'exclude' not in ds[i] and {k: v for k, v in d.items() if k != 'exclude'} == ds[i], (n, 'more than exclude differs from live')
    print(n, Q.entry_sha256(ds[i])[:12], '->', s[:12], json.dumps(d['exclude'])[:600]); ds[i] = d; rows.append((n, s))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{s}\tchanged\n' for n, s in rows))
print('gen', live['generation'][:12], '->', out['generation'])
