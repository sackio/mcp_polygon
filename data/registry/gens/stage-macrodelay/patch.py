#!/usr/bin/env python3
"""stage-macrodelay (thread-quantum-data-2 fd50225c): macro_surprise_alfred_v1 computed_delay_s 0 -> 600 + provenance. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'macro_surprise_alfred_v1'
E = '67b6cf36824620318e757ae388de0d92ed024be8ff03dc2b406bf89b5d60e2e3'; W = 'fcf6868ae248b3801eb220cc603469a220dec4cfb936dc9d3424b9f97943d26c'
new = json.load(open(f'{G}/entry.json')); assert Q.entry_sha256(new) == E
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']
i, = [i for i, x in enumerate(ds) if x['name'] == N]; ds[i] = new
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
assert out['generation'] == W, out['generation']
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{E}\tchanged\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
