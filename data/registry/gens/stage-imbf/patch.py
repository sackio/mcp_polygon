#!/usr/bin/env python3
"""stage-imbf: earnings_implied_move_1545 + 4,861 backfilled rows (quote dates 2026-10-06..12-22) and the label columns avail_basis, computed_at,
on_calendar_1545 (thread-quantum-navigator-2 d20230c1 step 1). No stamping change. File: gens/stage-imbf/out. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'earnings_implied_move_1545'); assert 'avail_basis' not in d['schema']
d['schema'].update({'avail_basis': 'string', 'computed_at': 'timestamp_ns_utc', 'on_calendar_1545': 'bool'})
d['provenance']['producer'] += ("; `live` = CronJob massive-earnings-implied-move-1545, from 2026-12-23. BACKFILL 2026-12-23 (`backfill`, `add-backfill`): 4,861 rows, quote dates "
    "2026-10-06..2026-12-22, same price rule; 11-27 (early close) cut at 12:45 ET. avail_basis: history | backfill | live. computed_at: when the row was computed (history: its first capture, "
    "2026-11-15T02:28:51Z). available_at = one minute after the cut on the quote date, NOT when the row existed: a history or backfill row is visible only from the capture that holds it. "
    "History and backfill rows list the reports that DID happen (known later), not the calendar of that day; on_calendar_1545 = the calendar showed this report date as confirmed at the "
    "cut (quote dates from 2026-10-21; null before, unknown). For a point-in-time event list take on_calendar_1545 = true.")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
