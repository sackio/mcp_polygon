#!/usr/bin/env python3
"""stage-top1500 (thread-quantum-data-13 b906bd81): the list's history starts 2016-11-30, pit_from still named the first session of the first build. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'top1500_dv_median12me_every_close5_pit_v1'
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
d = next(x for x in ds if x['name'] == N); old = Q.entry_sha256(d)
assert d['pit_from'] == d['revisions']['from'] == '2024-12-31', (d['pit_from'], d['revisions'])
d['pit_from'] = '2016-11-30'
if os.environ.get('FROM', '1') == '1': d['revisions']['from'] = '2016-11-30'
d['provenance']['producer'] += (' Sessions before 2024-12-31 were added by the 2026-12-25 build. type for sessions before 2026-11-14 comes from month-end '
                                'listing snapshots that are dated before the session but were captured later (ticker_snapshots_monthend pit_from 2026-11-14).')
new = Q.entry_sha256(d); assert new != old
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{new}\tchanged\n')
print(N, old[:12], '->', new, '; gen', live['generation'][:12], '->', out['generation'])
