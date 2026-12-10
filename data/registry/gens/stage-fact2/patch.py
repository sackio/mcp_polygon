#!/usr/bin/env python3
"""ticker_renames_pit_v1: provenance.kind computed -> fact (quantum-navigator a5eb0d18 12-10, plan:P20). Massive ticker_change/FIGI rows are vendor events; CIK-continuity rows now known_at = max(effective, linking evidence available_at), mcp_polygon@beb7589. Was
EDGAR's acceptanceDateTime, the vendor's own stamp of when the filing became public, so stamp_trusted stands; build_versions has
refused computed + stamp_trusted since quantum-feed 7867179fe. Only that entry moves. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); hit = 0
for e in ds:
    if e['name'].rstrip('/') == 'ticker_renames_pit_v1':
        assert e['provenance']['kind'] == 'computed' and e['stamping'].get('stamp_trusted'), e['name']
        e['provenance']['kind'] = 'fact'; hit += 1
assert hit == 1
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
