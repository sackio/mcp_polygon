#!/usr/bin/env python3
"""Signed gen (12-08, quantum-navigator b1b5d476): sponsor_ticker_map_pit_v1 rebuilt with vendor bulk delisting marks count as listed and a mapping closes at the
2nd consecutive unlisted snap (builders/sponsor_ticker_map_pit.py, mcp_polygon@HEAD).
pit_from = the first known_at. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
d = by['sponsor_ticker_map_pit_v1']; PF = os.environ['PIT_FROM']
d['pit_from'] = PF; d['revisions'] = {'class': 'versioned', 'from': PF}
d['provenance']['producer'] = d['provenance']['producer'].replace('mcp_polygon@f78bc7a', 'mcp_polygon@30f9136') + '; per-snapshot bulk marks listed; open while the ticker is listed under the mapped cik; close after 2 unlisted snaps'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
