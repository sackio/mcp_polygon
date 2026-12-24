#!/usr/bin/env python3
"""stage-earnts: benzinga_earnings_vintages_v1 event_time = the report's date + time in New York (new column event_at; was midnight), and a
report whose date, time or ticker changed is ended on its old date (superseded_utc -> tombstone), so one benzinga_id is live on one date
(quantum-navigator 2226f10e, audit N51/N53). key gains ticker so the ending reaches a read or push filtered by ticker. Install the staged
builder and the file it writes; capture the file; FULL store rebuild. Base: stage-fwdcal. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'benzinga_earnings_vintages_v1'
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = next(d for d in ds if d['name'] == N)
e['schema']['event_at'] = 'timestamp_ns_utc'; e['schema']['superseded_utc'] = 'timestamp_ns_utc'
e['schema']['row_hash'] = 'int64'; e['event_time_col'] = 'event_at'; e['key'] = ['benzinga_id', 'ticker']
e['planted_future'] = {'key': {'benzinga_id': '__planted__', 'ticker': '__planted__'}}
e['stamping']['avail_col'] = ['available_at', 'landed_at']   # both are set on an ending (else its landed_at is null and the door dates it by the build log); meta.json + catalog.json the same
e['provenance']['producer'] += (' event_at (= event_time) = date + time in New York as this version states them (no time: 23:59:59 that day). '
  'When a later version of the same benzinga_id moves the date, time or ticker, the row on the old one ends when that version became readable '
  '(superseded_utc): one benzinga_id is live on one date. date_status projected rows carry the vendor placeholder time.')
for k, v in al.items():
    if v.get('dataset') == N and v.get('event_col') == 'date': al[k] = dict(v, event_col='event_at')
al['event:fomc'] = dict(al['event:fomc'], event_col='event_at')   # the engine takes the alias's event_col over event_time_col: without this stage-oisess's 14:00 is not read
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
