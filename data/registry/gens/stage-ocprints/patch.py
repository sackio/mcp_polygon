#!/usr/bin/env python3
"""stage-ocprints (plan:P20, p1qb + p1pj). Assigned by thread-quantum-data-10 (8c08dd79) on quantum-navigator's go (0624194f).
The {a,b} globs need quantum-feed push 10 (c68c23bff, _lane_files) on master: older build_versions match 0 files. Publish after it.
stock_official_open_close_v2 gains a corrections file beside it, open_prints_v1 is read from the NAS copy with its served file: both versioned.
open_prints_v1 also says which exchange its open comes from (p1pj, reworded by thread-quantum-data-10 8b76fd22). Publish only after "files in place". BASE env = registry to apply on."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; by = {d['name']: d for d in ds}
v, o = by['stock_official_open_close_v2'], by['open_prints_v1']
assert v['storage']['glob'] == 'stock_official_open_close_v2.parquet' and v['revisions'] == o['revisions'] == {'class': 'immutable'}
v['storage']['glob'] = 'stock_official_open_close_v2{,_corrections}.parquet'; v['revisions'] = {'class': 'versioned'}
v['revisions']['from'] = os.environ.get('V2_FROM', '2026-12-28')   # the schema wants a date
o['storage'].update(location='/mnt/nas/data/quantum/refdata', glob='open-prints-v1{,-served}/day=*/part.parquet')
o['event_time_col'] = 'date'; o['revisions'] = {'class': 'versioned', 'from': '2026-12-28'}   # quantum-reviewer 212a69a: 11-25 would serve 11-25..12-27 up to a day late
o['provenance']['producer'] += (". Listing exchange's opening print, same rule as stock_official_open_close_v2 (qf-library 33). Corrected rows from 2026-11-25 on; the rows they replaced are in open-prints-v1-served.")
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]; assert {r[0] for r in rows} == {v['name'], o['name']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
