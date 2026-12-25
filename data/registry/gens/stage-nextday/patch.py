#!/usr/bin/env python3
"""stage-nextday: visible-time rule of two rankings (thread-quantum-data-13 4ecac3c3, b0d67d9b; quantum-navigator ddb8b244, a1584c7c; plan:P20): a row shows from the next day
00:00 ET at the earliest, because volume counts trades to 20:00 ET while most bars are visible from 17:16 ET. The producer texts change, and captures_from
keeps a rebuild off the older captures with the 17:16 ET versions; the new files are copied and captured after it, together with the publish. BASE env = registry to apply on.
At publish: gens/stage-nextday/selection_ranks_v1.py -> builders/ (qd-top1500me runs the live builders/ copy every weekday 21:50 ET), then the two files.
factor_fund_pit_v1 is not here: it waits for the ticker_sector_pit_v1 fix (stage-etffactor)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}; old = {d['name']: Q.entry_sha256(d) for d in ds}
W = ", and never before the next day 00:00 America/New_York (v counts trades to 20:00 ET, most bars are visible from 17:16 ET)"
E = {'dollar_volume_rank_pit_v1': ("available_at = the latest visible_at of that date's bars", W),
     'top1500_dv_median12me_every_close5_pit_v1': ("available_at = inputs_visible_at = max(visible_at of the window bars and of S's bars)", W.replace('the next day', 'S + 1 day'))}
for d in ds:
    if d['name'] in E:
        a, w = E[d['name']]; p = d['provenance']['producer']; assert p.count(a) == 1, d['name']; d['provenance']['producer'] = p.replace(a, a + w); d['revisions']['captures_from'] = os.environ.get('CAPTURES_FROM', '2026-12-25T17:00:00Z')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
ch = [(d['name'], Q.entry_sha256(d)) for d in ds if old[d['name']] != Q.entry_sha256(d)]; assert {n for n, _ in ch} == set(E)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh: fh.write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{h}\tchanged\n' for n, h in ch))
print('base', live['generation'][:12], 'gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
