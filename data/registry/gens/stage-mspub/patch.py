#!/usr/bin/env python3
"""stage-mspub: macro_surprise_alfred_v1 with the published figures and headline numbers first (quantum-navigator 4e568d55, thread-quantum-data-20 036326ea).
entry_proposed.json is theirs, signed quantum-reviewer@d9041ae; three values are filled in: computed_backfill_until and captures_from = CAP, the capture_at of
the first snapshot by the new builder, and the producer commit. Publish only after quantum-reviewer signs the final hash, with 0 running readers.
CAP and COMMIT come from final.json. BASE env = registry to apply on, OUT env = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); O = os.environ.get('OUT') or G
N = 'macro_surprise_alfred_v1'; f = json.load(open(f'{G}/final.json')); CAP, COMMIT = f['cap'], f['commit']
cap = [l.split('\t') for l in open(f'{R}/../refdata/_snapshots/{N}/_captures.tsv').read().splitlines()]
assert any(c[0].replace('+00:00', 'Z') == CAP for c in cap), 'no such capture'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; i = [d['name'] for d in ds].index(N)
e = json.load(open(f'{G}/entry_proposed.json')); assert e['name'] == N
e['stamping']['computed_backfill_until'] = CAP; e['revisions']['captures_from'] = CAP
p = e['provenance']['producer']; assert p.count('mcp_polygon@COMMIT') == 1
e['provenance']['producer'] = p.replace('mcp_polygon@COMMIT', 'mcp_polygon@' + COMMIT); ds[i] = e
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation']); print(json.dumps(e, indent=1))
