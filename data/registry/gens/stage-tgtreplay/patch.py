#!/usr/bin/env python3
"""stage-tgtreplay (quantum-data 74505eb8): new table vbt_targets_replay_v1. Needs store code 21078e847 or later. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'vbt_targets_replay_v1'
E = '07c76d51f210068e3da962a830b505e68ac71006ae1054473bd390fd9694cc0c'; W = 'e11e055a83feb9e7da602b62d3d8851e3d12f5c1715b4a3d9232cd17e9a781ec'
new = json.load(open(f'{G}/entry.json')); assert Q.entry_sha256(new) == E
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']
assert N not in [x['name'] for x in ds]; ds.append(new)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
assert out['generation'] == W, out['generation']
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{E}\tnew\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
