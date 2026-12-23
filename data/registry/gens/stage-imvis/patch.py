#!/usr/bin/env python3
"""stage-imvis: earnings_implied_move_1545 history and backfill rows visible at their own time (thread-quantum-navigator-2 d20230c1 step 2, quantum-reviewer dd38f6af).
Needs quantum-feed _backfill_rows (staging/build_versions-backfill-visible-1223.patch) live first, then a fresh capture folder holding gens/stage-imvis/out. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'earnings_implied_move_1545'); assert 'computed_at_col' not in d['stamping']
d['stamping'].update({'computed_at_col': 'computed_at', 'computed_backfill_s': 7200, 'computed_delay_s': 0,
                      'computed_backfill_until': '2026-12-24T14:00:00Z', 'computed_backfill_unless_false': 'on_calendar_1545'})
d['pit_from'] = '2019-01-02'; d['revisions']['from'] = '2019-01-02'
p = d['provenance']['producer']
def r(a, b):
    global p
    assert p.count(a) == 1, a
    p = p.replace(a, b)
r(", NOT when the row existed: a history or backfill row is visible only from the capture that holds it. ",
  ". History and backfill rows are visible from it (store minute rounding: 15:47 ET, 12:47 on an early close), because the option prices were public then; the row itself was "
  "computed at computed_at. A row with on_calendar_1545 = false is visible only from the capture that holds it. ")
r("null before, unknown). For a point-in-time event list take on_calendar_1545 = true.",
  "null before: the event list is ASSUMED, nobody recorded it that day). From 2026-10-21, 137 of 2,011 backfilled rows with a move (6.8%) were not on the calendar. "
  "The 77 history rows quoted on 14 early-close days were priced again on 2026-12-23 with the 12:45 ET cut.")
d['provenance']['producer'] = p
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
