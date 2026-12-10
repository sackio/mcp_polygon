#!/usr/bin/env python3
"""russell_recon_dates_v1 (CHANGED): every recon from 2016 (2016-2018 from the first Wayback capture of the undated ftserussell.com
schedule releases; 2021, 2024, 2025 from LSEG releases via Wayback), so a missing row is no longer a missing recon
(quantum-navigator ASSIGN 12-10 3bf17755; plan:P20). Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'russell_recon_dates_v1')
e['pit_from'] = '2016-03-06'; e['revisions'] = {'class': 'versioned', 'from': '2016-03-06'}
e['provenance']['producer'] = ('data/registry/builders/russell_recon_dates_v1.py: every Russell US indexes reconstitution from 2016, each read on its '
  'FTSE Russell / LSEG schedule release; recon_date = changes effective after the US close; known_at = release day 23:59 ET, or for an undated '
  'release page (2016-2018) its first Wayback capture; rank_day as released. Not derived from a rule (2017/2018/2023 were not the last Friday '
  'of June). From 2026 two cycles (june, december). No rows before 2016')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
