#!/usr/bin/env python3
"""stage-ssr (quantum-data 3b31ce96): adds us_ssr_pit_v1. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); S = '/mnt/store/zquantum/qf-data/staging/am-1230'
WANT = {'us_ssr_pit_v1': '37fb1031c5366f15'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
rows = []
for n, h in WANT.items():
    assert not any(x['name'] == n for x in ds) and n not in al, n
    d = json.load(open(f'{S}/{n}.entry.json')); s = Q.entry_sha256(d); assert s.startswith(h), (n, s); ds.append(d); rows.append((n, s))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{s}\tnew\n' for n, s in rows))
print(rows, 'gen', live['generation'][:12], '->', out['generation'])
