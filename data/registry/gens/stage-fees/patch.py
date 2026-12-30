#!/usr/bin/env python3
"""stage-fees (quantum-data 98a89455): adds broker_fee_schedule_v1 and measured_fill_costs_v1. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); S = '/mnt/store/zquantum/qf-data/staging/fees-1230'
WANT = {'broker_fee_schedule_v1': 'dd66fda3cbf86115', 'measured_fill_costs_v1': '13e3ad89ec39086a'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
rows = []
for n, h in WANT.items():
    assert not any(x['name'] == n for x in ds) and n not in al, n
    d = json.load(open(f'{S}/{n}.entry.json')); s = Q.entry_sha256(d); assert s.startswith(h), (n, s); ds.append(d); rows.append((n, s))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{s}\tnew\n' for n, s in rows))
print(rows, 'gen', live['generation'][:12], '->', out['generation'])
