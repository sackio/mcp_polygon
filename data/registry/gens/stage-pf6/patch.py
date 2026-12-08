#!/usr/bin/env python3
"""Signed gen (12-08, book taxonomy, Ben #quantum-navigator 15:26Z): the two stores quantum-reviewer@689fc1f refused in stage-pf4, restamped.
sec_ftd_semimonthly: available_at = min(zip HTTP Last-Modified, period end + 41 d) (finra_shortvol_ftd.py restamp_ftd, bb08b6a; job
  massive-ftd-restamp-1208b). 141 files by Last-Modified, 265 by end+41 d (incl. 17 whose Last-Modified is 1970-01-01). 41 d MODELLED:
  measured 2026-06a..11a; Wayback 2018-19 listing captures show no file absent past 18 d (n=21) (quantum-reviewer f53c96d9).
  MEASURED 12-08 over 23,232,197 rows: 0 with available_at < settlement_date; lag 14..57 d; first available_at 2009-09-25 -> pit_from.
fred_md_vintages NEW (key vintage|series|date): available_at = min(first-seen, month end + 31 d); rev vintages at first-seen
  (fred_md_vintages.py restamp, a98551f; quantum-reviewer 6f52d432). MODELLED; pre-2015 vintages are later reconstructions.
  First available_at 1999-10-01T23:59:59Z -> pit_from 1999-10-01. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
assert 'fred_md_vintages' not in by
fm = {'name': 'fred_md_vintages', 'publisher': 'massive', 'owner': 'massive',
      'schema': {'vintage': 'string', 'series': 'string', 'date': 'timestamp[ns]', 'value': 'float64', 'available_at': 'timestamp_us_utc'},
      'key': ['vintage', 'series', 'date'], 'event_time_col': 'date',
      'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'us'},
      'frontier': {'kind': 'schedule', 'schedule': 'daily 07:00 America/New_York via registry-daily-regen (refresh_misc.py); new vintage monthly'},
      'revisions': {'class': 'versioned', 'from': '1999-08-31'}, 'pit_from': None,
      'provenance': {'kind': 'model', 'producer': 'FRED-MD (McCracken-Ng, St. Louis Fed) monthly vintages 1999-08.. via builders/fred_md_vintages.py (refresh_misc.py daily). available_at MODELLED = min(first-seen, month end + 31 d) (live first-seen 3.55-4.74 d; Wayback current.csv digest changes, largest proven-absent 25.25 d); rev vintages at first-seen; pre-2015 vintages are later reconstructions', 'cutoff': '2026-12-08T23:59:59-05:00'},
      'planted_future': {'key': {'vintage': '__planted__', 'series': '__planted__', 'date': '2099-01-01'}},
      'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live']}
ds.append(fm); by['fred_md_vintages'] = fm
for n, pf in [('sec_ftd_semimonthly', '2009-09-25'), ('fred_md_vintages', '1999-10-01')]:
    d = by[n]; assert d.get('pit_from') is None, n; d['pit_from'] = pf
    if 'replay' not in d['modes']: d['modes'] = d['modes'] + ['replay']
by['sec_ftd_semimonthly']['provenance'] = {'kind': 'model', 'producer': 'SEC fails-to-deliver zips via builders/finra_shortvol_ftd.py; available_at MODELLED = min(zip Last-Modified, period end + 41 d) (bound measured 2026-06a..11a; Wayback 2018-19 n=21 none absent past 18 d)', 'cutoff': '2026-12-08T23:59:59-05:00'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
