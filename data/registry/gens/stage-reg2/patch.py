#!/usr/bin/env python3
"""stage-reg2: stamping.stamp_trusted on cftc_cot_tff, econ_calendar, econ_release_calendar_v2_pit (all provenance.kind fact). Their stores
(quantum-data p1i2, gen 8f2302b78459) are built from snapshot captures, so build_versions floored every row at its first capture: min visible_at
2026-11-15/11-18, and qf-store serves 0 rows for any replay day before that (measured 12-11 18:40Z in pod qf-store). cftc_cot_legacy/disagg,
same stamping but built from the catalog file, serve from 2000/2009. Trusted stamps: COT available_at = Friday(report+3d)+1 business day 15:30 ET
with shutdown holds (builders/cftc_cot.py 8e092aa); econ_calendar event_at (the release instant); econ_release_calendar_v2_pit schedule_known_at
(builders/calendar_pit.py 6f71649: rescheduled rows at the release itself). Retraction applies (newest capture drops a stamp it no longer holds).
Residual: a CFTC or calendar-vendor restatement of an old row that the first capture already holds is served from the original stamp, not the
restatement time. Patched onto the live gen. plan:P20 (massive/p0og)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for n in ('cftc_cot_tff', 'econ_calendar', 'econ_release_calendar_v2_pit'):
    d = next(x for x in ds if x['name'] == n)
    assert d['provenance']['kind'] == 'fact', (n, d['provenance']['kind'])
    assert not d['stamping'].get('stamp_trusted'), n
    d['stamping'] = {**d['stamping'], 'stamp_trusted': True}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
