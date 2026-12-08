#!/usr/bin/env python3
"""Signed gen (12-08, thread-quantum-navigator-5 0a45db88): frontier.max_age_s so a screen ahead of its day reads a store through
its frontier while the frontier is younger than this (engine qnav/n5-store-reach), sized from MEASURED capture gaps 11-16..12-08:
benzinga_earnings_vintages_v1 max gap 27.2 h (Thanksgiving), routinely 24 h -> 129600 (36 h);
sec_filing_events_v2 max gap 23.5 h (daily ~05:00 + ~07:10 ET, weekends included) -> 93600 (26 h).
Schedule texts corrected to what runs. us_equity_rth_sessions_v1 schedule names quantum-data's CronJob qd-sessions-asof. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
by['benzinga_earnings_vintages_v1']['frontier'] = {'kind': 'schedule', 'schedule': 'captures ~06:50 and ~17:50 America/New_York daily (some days one); max_age_s from measured max gap 27.2 h', 'max_age_s': 129600}
by['sec_filing_events_v2']['frontier'] = {'kind': 'schedule', 'schedule': 'daily ~05:00 and ~07:10 America/New_York, weekends included; max_age_s from measured max gap 23.5 h', 'max_age_s': 93600}
f = by['us_equity_rth_sessions_v1']['frontier']; f['schedule'] = 'daily 23:00 America/New_York, quantum-data CronJob qd-sessions-asof (rebuild on source change, else frontier advances); table covers to 2028-12-29'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
