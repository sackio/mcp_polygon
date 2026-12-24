#!/usr/bin/env python3
"""stage-fwdcal: calendars whose rows are known before their date. With frontier.kind 'schedule' the door cuts every window at the last
capture, so no upcoming date is ever served; 'forward_schedule' serves up to the newest event_time visible by as_of (store_door._plan).
quantum-reviewer 2a97fdbb. No store rebuild. forward_schedule stores are not indexed: drop econ_release_calendar_v2_pit and
macro_release_calendar_pit_v1 from the store's index list at the next restart. Base: stage-oisess. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n in ('fomc_calendar_v3_pit', 'econ_release_calendar_v2_pit', 'macro_release_calendar_pit_v1', 'lockup_expiration_v1',
          'crypto_utc_sessions_v1', 'benzinga_estimates_pit_v1'):
    assert by[n]['frontier']['kind'] == 'schedule'; by[n]['frontier']['kind'] = 'forward_schedule'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
