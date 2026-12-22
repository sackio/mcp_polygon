#!/usr/bin/env python3
"""stage-cd (on stage-ck b438fd9b3e7a): frontier.expected_gap_days for 143 stores from quantum-data's derivation
(thread-quantum-data-4 0d17070a, re massive/p131; store-cadence-1222.json sha256 0cb1f32f52d5f12b, rule on quantum-feed 4352309ce).
Omitted (field dropped): sec_nt_live_v1 (event-driven), political_polls_v1 (cron paused by Ben). Plus cik_ticker_monthend_pit_v1
a RESTATED note in the producer text for the stage-ck backfill (revisions has no field for it) (quantum-reviewer 9fbf57b condition). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('b438fd9b3e7a'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
cad = json.load(open(f'{G}/store-cadence-1222.json'))
for n, v in cad['stores'].items():
    by[n].setdefault('frontier', {'kind': 'schedule'})['expected_gap_days'] = int(v['expected_gap_days'])
for n in cad['omitted']:
    by[n]['frontier'].pop('expected_gap_days', None)
c = by['cik_ticker_monthend_pit_v1']
assert 'RESTATED 2026-12-22' not in c['provenance']['producer']
c['provenance']['producer'] += ('. RESTATED 2026-12-22 (gen b438fd9b3e7a, in-place correction): 7,744 rows with available_basis '
    'backfill_next_snap were added to past snaps; replays before and after that gen differ on exactly those rows (the registry '
    'schema has no revisions field for this, so it is recorded here).')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
