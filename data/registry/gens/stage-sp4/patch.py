#!/usr/bin/env python3
"""Signed gen (12-08, quantum-navigator b1b5d476, a6629f52 pk6 classes): sponsor_ticker_map_pit_v1 rebuilt at mcp_polygon@d0496cd: no low (one-token)
maps; medium only as sole candidate; bulk marks listed only in their own month; reuse (ticker active only under another cik) and a
confirmed own delisting close at once; a closed key reopens when its ticker is active again under the mapped cik.
pit_from = the first known_at. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
d = by['sponsor_ticker_map_pit_v1']; PF = os.environ['PIT_FROM']
d['pit_from'] = PF; d['revisions'] = {'class': 'versioned', 'from': PF}
import re; d['provenance']['producer'] = re.sub(r'mcp_polygon@[0-9a-f]+', 'mcp_polygon@d0496cd', d['provenance']['producer']).split('; per-snapshot bulk marks')[0] + '; bulk marks listed only in their own month; no one-token (low) maps, medium only as sole candidate; close after 2 unlisted snaps, at once on ticker reuse or a confirmed own delisting; reopen when active again under the mapped cik'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
