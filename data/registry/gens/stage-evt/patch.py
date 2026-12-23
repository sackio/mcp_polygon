#!/usr/bin/env python3
"""stage-evt: event_time is the period or date the row is ABOUT, not when it became known (quantum-data 67765386, thread-quantum-library-13 32440af0).
ff6_monthly_usa_v1, aqr6_monthly_usa_v1: event_time_col available_at -> period_end, latest_per [factor, period] (as factor_returns_v1: a reader gets one row
per month, the newest known at as_of; before, one capture's revised September and new October shared an event_time). pit_from stays 2005-03-01, so the
January and February 2005 months are no longer in a window read.
russell_recon_dates_v1: known_at -> recon_date (a date ahead of known_at, so frontier.kind forward_schedule: store_door._plan would otherwise cut it off).
visible_at unchanged, no bytes change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
by = {x['name']: x for x in ds}
for n in ('ff6_monthly_usa_v1', 'aqr6_monthly_usa_v1'):
    d = by[n]; assert d['event_time_col'] == 'available_at' and 'latest_per' not in d['stamping'], n
    d['event_time_col'] = 'period_end'; d['stamping']['latest_per'] = ['factor', 'period']
d = by['russell_recon_dates_v1']; assert d['event_time_col'] == 'known_at' and d['frontier'] == {'kind': 'schedule'}
d['event_time_col'] = 'recon_date'; d['planted_future']['key']['recon_date'] = '2099-01-01'
d['frontier'] = {'kind': 'forward_schedule', 'schedule': 'manual: a row is added when FTSE Russell publishes a reconstitution schedule'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
