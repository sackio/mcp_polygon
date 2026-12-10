#!/usr/bin/env python3
"""security_type_monthend_pit_v1 + cik_ticker_monthend_pit_v1: storage snapshots -> file (quantum-navigator 12-10 09:26Z yes, plan:P20).
In snapshots mode the versions store stamped every row at its first capture (security_type 2026-12-07 05:38:24Z, cik 2026-12-06),
so replay before 12-07 saw no rows. In file mode visible_at = visible.py's rule on available_at (minute + 60 s):
modelled_snap+1d = snap+1d 00:00 ET, fetched = fetch time, bar_no_snap / filled_earlier_snap >= snap+1d. Measured 12-10: 0 rows in
either lane with available_at before snap+1d 00:00 ET (so none before the month-end close); every row keeps available_basis.
storage is a serving field: entry_sha256 unchanged, generation moves. quantum-data rebuilds both stores."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
REF = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
n = 0
for d in ds:
    if d['name'] in ('security_type_monthend_pit_v1', 'cik_ticker_monthend_pit_v1'):
        assert (d.get('storage') or {}).get('format') in ('snapshots', 'versions', None), d.get('storage')
        d['storage'] = {'format': 'file', 'location': REF, 'glob': d['name'] + '.parquet'}; n += 1
assert n == 2
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
