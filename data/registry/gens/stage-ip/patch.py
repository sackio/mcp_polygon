#!/usr/bin/env python3
"""stage-ip (on stage-es 1084f8706cf9): insider_replay_scores gets pit_from 2026-11-27 (quantum-data 0a839e9c, navigator 03d6dc29 item 4).
The entry had pit_from null, so the door refused every window (before_pit_from). 2026-10-14 is the first avail_date of the live_vintage
rows, which tradedesk's td-insider-nightly captured as live_scores_hist/<D>.parquet and which carry their observed landing time as
available_at (first 2026-10-20 11:48Z). Before it, every row is the backfilled fold model (backfilled=True, 2016-01-04..2026-10-13).
But the entry is computed without stamp_trusted, so build_versions clips rows to the first snapshot (2026-11-27T0755,
quantum-reviewer 5f4f65c8): a 10-14 pit_from would grant windows 10-14..11-27 that serve nothing, which reads as no insider activity.
pit_from = revisions.from = 2026-11-27, as for insider_daily_parquet; serving the 10-20 live landings needs stamp_trusted, a separate request. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('1084f8706cf9'), live['generation']
ds = live['datasets']; e = next(d for d in ds if d['name'] == 'insider_replay_scores')
assert e.get('pit_from') is None, e.get('pit_from')
e['pit_from'] = '2026-11-27'
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
