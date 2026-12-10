#!/usr/bin/env python3
"""us_equity_rth_sessions_v2 (NEW): v1 + every calendar field as data (session_type incl HOLIDAY rows + holiday_name, half_day, open/close/pre_open/post_close minutes ET, tdow/tdtw, tdom/tdtm, tdoq/tdtq, tdoy/tdty),
as-of each session, versioned at each known_at the published calendar changed (quantum-navigator ASSIGNs 12-10 aca47581 + a6517b1a item 1, memo 8adf009b, Ben
#quantum-navigator 12:36 ET: calendar fields come from a store, not qf-library; plan:P20). Builder builders/us_equity_rth_sessions_v2.py
derives it from v1's append-only history; stamping/frontier/revisions as v1. Patched onto the live gen."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'us_equity_rth_sessions_v2'
assert N not in old
v1 = next(d for d in ds if d['name'] == 'us_equity_rth_sessions_v1')
e = copy.deepcopy(v1); e['name'] = N; e['owner'] = 'quantum-data'
sch = {'date': 'string', 'session_type': 'string', 'holiday_name': 'string', 'half_day': 'bool', 'open_ns': 'int64', 'close_ns': 'int64'}
for f in ('open_min', 'close_min', 'pre_open_min', 'post_close_min', 'tdow', 'tdtw', 'tdom', 'tdtm', 'tdoq', 'tdtq', 'tdoy', 'tdty'): sch[f] = 'int64'
sch.update(known_at='timestamp_us_utc', source_rows_sha256='string')
e['schema'] = sch
e['frontier']['schedule'] = ('daily 23:00 America/New_York, quantum-data CronJob qd-sessions-asof (v2 rebuilt from v1 after it; rebuild on '
                             'source change, else frontier advances); table covers to 2028-12-29')
e['provenance'] = {'kind': 'fact', 'producer': ('data/registry/builders/us_equity_rth_sessions_v2.py: a pure function of us_equity_session_phases_v1 '
    'version history + exchange_calendars XNYS 4.13.2 holiday names (HOLIDAY rows known from the table start, Ben a9g). For each distinct phases known_at T the table visible at T is recomputed and a row versioned '
    'where values changed, known_at = T (so a closure notice re-versions its week/month/quarter/year counts at the notice). Fields = qf-library '
    'CALENDAR_SURFACES/SESSION_SURFACES semantics: tdo* 1-based, tdt* sessions left after (0 on last); tdo* NULL in the table first period, '
    'tdt* NULL in its last; CLOSED/HOLIDAY rows carry null session fields; *_min = minutes after midnight ET. Append-only: refuses if stored rows differ.')}
e['storage'] = {'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}
ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
