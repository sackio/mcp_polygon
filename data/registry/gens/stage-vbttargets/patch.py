#!/usr/bin/env python3
"""stage-vbttargets (quantum-data d65ace78): new log table vbt_targets_v1. Needs store code 1b25e4eb2 or later. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'vbt_targets_v1'
E = '46667cc161fadef58393bf7b44c045a601a85221fdda3952e02d09a6ad1ba882'; W = 'e6c9715f09454d7741071987a7a1c0296a9f671c8c7c340b4d098b1fedf4221f'
new = json.load(open(f'{G}/entry.json')); assert Q.entry_sha256(new) == E
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']
assert N not in [x['name'] for x in ds]; ds.append(new)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
assert out['generation'] == W, out['generation']
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{E}\tnew\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
