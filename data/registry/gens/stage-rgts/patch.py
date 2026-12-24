#!/usr/bin/env python3
"""stage-rgts: benzinga_ratings_vintages_v1 and benzinga_guidance_vintages_v1 as stage-earnts did earnings: event_time = date + time in New York
(event_at; was midnight), and a row whose date, time or ticker changed ends on its old one (superseded_utc -> tombstone); key gains ticker
(quantum-navigator ef4ef45e). Guidance frontier -> forward_schedule: a few rows are dated later than their capture and a schedule frontier
would hide them until the next capture after that hour. Install this stage's builder (it replaces stage-earnts's; earnings output is the same) and
the files it writes; capture into a fresh folder; FULL rebuild of both stores. Base: stage-earnts. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for N in ('benzinga_ratings_vintages_v1', 'benzinga_guidance_vintages_v1'):
    e = next(d for d in ds if d['name'] == N)
    e['schema']['event_at'] = 'timestamp_ns_utc'; e['schema']['superseded_utc'] = 'timestamp_ns_utc'
    e['schema']['row_hash'] = 'int64'; e['event_time_col'] = 'event_at'; e['key'] = ['benzinga_id', 'ticker']
    e['planted_future'] = {'key': {'benzinga_id': '__planted__', 'ticker': '__planted__'}}
    e['provenance']['producer'] += ('. event_at (= event_time) = date + time in New York as this version states them; 00:00:00 is a vendor '
      'placeholder on some rows (mostly 2014-2016). When a later version of the same benzinga_id moves the date, time or ticker, the row on the '
      'old one ends when that version became readable (superseded_utc)')
    st = e['stamping']; del st['visible_is_capture']; st['stamp_trusted'] = True; st['captured_col'] = 'landed_at'   # as benzinga_earnings_vintages_v1:
    e['provenance']['kind'] = 'fact'   # vendor fields plus our landing stamp, nothing computed. 'computed' floors a row at the capture holding it, so a
    # rebuild from new-format captures would date all history at the publish day; landed_at is when the version became readable (builder docstring)
    e['provenance']['producer'] += '. KIND fact, as the earnings log (stage-bzk): vendor fields and our landed_at stamp, the instant a version became readable in this file'
    if 'guidance' in N: e['frontier'].update(kind='forward_schedule')
    for k, v in al.items():
        if v.get('dataset') == N and v.get('event_col') == 'date': al[k] = dict(v, event_col='event_at')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
