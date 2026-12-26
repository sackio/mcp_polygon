#!/usr/bin/env python3
"""stage-oirank: options_oi_rank_pit_v1 frontier.schedule names the daily rebuild, no other change (thread-quantum-data-14 c44e1877).
Publish only after thread-quantum-data-14 says qd-oi-rank is running, quantum-reviewer signs and quantum-navigator says so. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'options_oi_rank_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
e, = [d for d in ds if d['name'] == N]; assert 'no timed refresh yet' in e['frontier']['schedule']
e['frontier']['schedule'] = 'Mon-Fri 08:20 America/New_York (CronJob quantum-feed/qd-oi-rank, data/registry/builders/selection_ranks_v1.py)'
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(old[N], '->', rows[0][1]); print('gen', live['generation'][:12], '->', out['generation'])
