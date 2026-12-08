#!/usr/bin/env python3
"""Signed gen (12-08, book taxonomy, Ben #quantum-navigator 15:26Z via quantum-navigator f486ece5 item 3): pit_from on five
row-rule stores that _asof_index refused with 'row rule but no pit_from'. Each already gates rows by a per-row availability column,
MEASURED 12-08 over the whole file (0 nulls; 0 rows with available_at before the event date):
finra_short_volume_daily  available_at = date 18:00 ET (FINRA schedule, inferred), first 2009-08-03 22:00Z -> pit_from 2009-08-03
sec_ftd_semimonthly       available_at = half-month end + 15 d (conservative), first 2009-08-30 -> pit_from 2009-08-30
fred_md_vintages          available_at = last day of the vintage month (conservative), first 1999-08-31 -> pit_from 1999-08-31
benzinga_news_ticker_ts   published_at = Benzinga publish time (vendor stamp; history is a backfill), first 2009-04-27 -> pit_from 2009-04-27
fred_md_vintages is NEW (was excluded: no key) with key vintage|series|date. fundamentals_pit_v1       available_at_utc = max(EDGAR acceptance, landed_at), first 2015-01-10 12:45Z -> pit_from 2015-01-10
modes += replay (unsigned). plan:P20"""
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
      'provenance': {'kind': 'fact', 'producer': 'FRED-MD (McCracken-Ng, St. Louis Fed) monthly vintages 1999-08.., builders via refresh_misc.py; history available_at = last day of the vintage month (conservative), new vintages first_seen'},
      'planted_future': {'key': {'vintage': '__planted__', 'series': '__planted__', 'date': '2099-01-01'}},
      'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live']}
ds.append(fm); by['fred_md_vintages'] = fm
for n, pf in [('finra_short_volume_daily', '2009-08-03'), ('sec_ftd_semimonthly', '2009-08-30'), ('fred_md_vintages', '1999-08-31'), ('benzinga_news_ticker_ts', '2009-04-27'), ('fundamentals_pit_v1', '2015-01-10')]:
    d = by[n]; assert d.get('pit_from') is None, n; d['pit_from'] = pf
    if 'replay' not in d['modes']: d['modes'] = d['modes'] + ['replay']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
