#!/usr/bin/env python3
"""stage-msalfred: macro_surprise_alfred_v1 serves its history at the release's own time (quantum-navigator 828942e4, thread-quantum-data-20 4839670c,
fcf4addf). The new entry is entry_part2.json (theirs, quantum-reviewer 5ac3b220 part 1) with three values filled in: computed_backfill_until and
captures_from = CAP, the capture_at of the first snapshot by the patched builder, and the producer commit = COMMIT.
Publish only after quantum-reviewer signs the final hash and quantum-navigator says so. BASE env = registry to apply on, OUT env = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); O = os.environ.get('OUT') or G
N = 'macro_surprise_alfred_v1'; CAP = '2026-12-27T02:37:30Z'; COMMIT = '7c845187'
cap = [l.split('\t') for l in open(f'{R}/../refdata/_snapshots/{N}/_captures.tsv').read().splitlines()]
assert any(c[0].replace('+00:00', 'Z') == CAP for c in cap), 'no such capture'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; i = [d['name'] for d in ds].index(N)
e = json.load(open(f'{G}/entry_part2.json')); assert e['name'] == N
e['stamping']['computed_backfill_until'] = CAP; e['revisions']['captures_from'] = CAP
p = e['provenance']['producer']; w = [x for x in ('77ec456', '7c845187') if x in p]; assert len(w) == 1 and p.count(w[0]) == 1, w
e['provenance']['producer'] = p.replace(w[0], COMMIT); ds[i] = e
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation']); print(json.dumps(e, indent=1))
