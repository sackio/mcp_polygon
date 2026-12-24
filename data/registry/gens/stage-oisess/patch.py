#!/usr/bin/env python3
"""stage-oisess: options_oi_underlying_v2 gains oi_session (the session the count belongs to) and oi_doubled (vendor counted twice);
fomc_calendar_v3_pit event_time moves from midnight to the scheduled statement time (new column event_at); macro_release_calendar_pit_v1
expected gap 22 -> 380 days (yearly calendar, quantum-data b9987be9). Install the two builders and files with it; both stores need a full
rebuild. Base: stage-treas. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
o = by['options_oi_underlying_v2']; sc = {}
for k, v in o['schema'].items():
    sc[k] = v
    if k == 'underlying': sc['oi_session'] = 'string'
    if k == 'total_oi': sc['oi_doubled'] = 'bool'
o['schema'] = sc
o['provenance']['producer'] += (' oi_session = the session whose close the count belongs to (the XNYS session before date): read split effects by it. A whole-number '
  'forward split shows from the row whose oi_session is the split day; reverse and fractional splits do not change the count. oi_doubled = the vendor '
  'counted the underlying twice that day (from 2026-11-24; mostly the session after a dividend or reverse split; 59 of 61 one-day doubles flagged through 12-23, 5 other rows flagged): skip those rows.')
f = by['fomc_calendar_v3_pit']; f['schema']['event_at'] = 'timestamp_ns_utc'; f['event_time_col'] = 'event_at'
f['provenance']['producer'] += ('. event_at (= event_time) = decision_date at the statement time set beforehand: 14:15 ET through 2013-01-30, 12:30 on the eight 2011-12 '
  'press-conference days, 14:00 after; 00:00 ET for unscheduled, call and notation-vote rows and 2003-09-15, which had no set time. The 12:30 and 14:00 '
  'times were announced after the Dec 1 stamp of their year (2011 and 2013)')
by['macro_release_calendar_pit_v1']['frontier']['expected_gap_days'] = 380
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
