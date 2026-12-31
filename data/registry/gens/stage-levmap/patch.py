#!/usr/bin/env python3
"""stage-levmap (quantum-data 883dacb8, a37489f7): wording of levinv_map_pit_v1 (producer, daily schedule) and options_oi_rank_pit_v1 (producer). BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); W = {'levinv_map_pit_v1': '6923bf605bdec940815c9f9aca58b4f06a2ec69dc5d1c91d22b7a171e4b9cc67', 'options_oi_rank_pit_v1': 'c144ecc757e0e4b43cebf8d172bdebe5bd8e5c77acae3323e8baa6951923b95b'}
F = {'levinv_map_pit_v1': 'levinv_map_pit_v1.entry.new.json'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
for N, H in W.items():
    new = json.load(open('/mnt/store/zquantum/qf-data/staging/levmap-1230/' + F.get(N, N + '.entry.json'))); assert Q.entry_sha256(new) == H
    i, = [k for k, x in enumerate(ds) if x['name'] == N]; old = ds[i]
    for k in sorted(set(old) | set(new)):
        if old.get(k) != new.get(k): print(N, k, '\n  OLD', old.get(k), '\n  NEW', new.get(k))
    ds[i] = new
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{N}\t{H}\tchanged\n' for N, H in W.items()))
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
