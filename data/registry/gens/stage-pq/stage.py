#!/usr/bin/env python3
"""Stage gen pq (12-03, pd3): alfred_vintages_v1 new + keys/known_at for cboe_putcall_daily, cboe_vix_term_structure, cboe_vx_history_pre2013, vix_daily_cboe.
Builds a scratch registry from copies of catalog/meta/asof with this dir's overlays, then a TARGETED gen
(live entries untouched; only the overlay names taken from the scratch build). Writes registry_v0.json and
entries_to_sign.tsv here. Usage: stage.py SCRATCH_DIR"""
import json, os, shutil, subprocess, sys
R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'; G = R + '/gens/stage-pq'; S = sys.argv[1]
sys.path.insert(0, '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline')
from qfdata.asof import registry as Q
os.makedirs(S, exist_ok=True)
for f in ('catalog.json', 'meta.json', 'asof_v0.json', 'registry_v0.py'):
    shutil.copy(f'{R}/{f}', f'{S}/{f}')
ov = json.load(open(f'{G}/overlays.json'))
NEW = []
a = json.load(open(f'{S}/asof_v0.json')); a['datasets'].update(ov)
json.dump(a, open(f'{S}/asof_v0.json', 'w'), indent=1)
subprocess.run([sys.executable, f'{R}/capture_entries.py', '--out', S], check=True, stdout=subprocess.DEVNULL)
subprocess.run([sys.executable, f'{S}/registry_v0.py', '--out', f'{S}/registry_v0.json', '--captures', f'{S}/capture_v0.json'], check=True)
st = {d['name']: d for d in json.load(open(f'{S}/registry_v0.json'))['datasets']}
live = json.load(open(f'{R}/registry_v0.json'))
names = list(ov) + NEW
miss = [n for n in names if n not in st]
if miss:
    sys.exit(f'not exported by scratch build: {miss} (see {S}/registry_v0_excluded.tsv)')
ds = [d for d in live['datasets'] if d['name'] not in names] + [st[n] for n in names]
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds), 'datasets': ds}
Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    old = {d['name'] for d in live['datasets']}
    for n in names:
        fh.write(f"{n}\t{Q.entry_sha256(st[n])}\t{'changed' if n in old else 'new'}\n")
print('gen', out['generation'], 'datasets', len(ds), 'live', len(live['datasets']))
print(open(f'{G}/entries_to_sign.tsv').read())
