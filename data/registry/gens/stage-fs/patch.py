#!/usr/bin/env python3
"""Signed gen (12-08, book taxonomy blocker 1, Ben #quantum-navigator 17:30Z; massive/p0iu): sec_fsds_pit NEW (was excluded: no key,
and `accepted` naive ET). builders/sec_fsds_pit_stamp.py (mcp_polygon@e74b856, job massive-fsds-stamp-1208) appended in place:
accepted_utc (naive ET -> UTC) and available_at_utc = EDGAR dissemination of accepted_utc (acceptance itself on an SEC business day
before 17:30 ET, else 06:00 ET next SEC business day; quantum-feed@83859be06 rule). MEASURED over 23,429,754 rows: 0 null, 0 with
available_at_utc < accepted_utc; first available_at_utc 2009-04-15T20:44Z -> pit_from 2009-04-15. Key adsh|tag|version|ddate|qtrs|uom:
6 keys (12 rows, 2011-12 filings) carry two values because FSDS coreg/segments were dropped at build; stamped, left as is.
modes = replay only: the file is the FSDS bulk set 2009Q1..2026Q3 built 2026-10-10 and nothing refreshes it; the live as-filed
counterpart is fundamentals_pit_v1 / sec_company_facts. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
assert 'sec_fsds_pit' not in by
S = {'adsh': 'string', 'tag': 'string', 'version': 'string', 'ddate': 'timestamp[ns]', 'qtrs': 'int64', 'uom': 'string', 'value': 'float64',
     'cik': 'string', 'name': 'string', 'sic': 'string', 'form': 'string', 'period': 'timestamp[ns]', 'fy': 'float64', 'fp': 'string',
     'filed': 'timestamp[ns]', 'accepted': 'timestamp[ns]', 'prevrpt': 'string', 'detail': 'string', 'is_amendment': 'bool',
     'is_first_filing': 'bool', 'accepted_utc': 'timestamp_us_utc', 'available_at_utc': 'timestamp_us_utc'}
ds.append({'name': 'sec_fsds_pit', 'publisher': 'massive', 'owner': 'massive', 'schema': S,
           'key': ['adsh', 'tag', 'version', 'ddate', 'qtrs', 'uom'], 'event_time_col': 'ddate',
           'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at_utc', 'avail_unit': 'us'},
           'frontier': {'kind': 'schedule', 'schedule': 'none: SEC FSDS bulk set 2009Q1..2026Q3 built 2026-10-10; no refresh job (replay only)'},
           'revisions': {'class': 'immutable'}, 'pit_from': '2009-04-15',
           'provenance': {'kind': 'fact', 'producer': 'SEC EDGAR Financial Statement Data Sets 2009Q1..2026Q3 (as filed); available_at_utc = EDGAR dissemination of the acceptance (builders/sec_fsds_pit_stamp.py, mcp_polygon@fb799f6): same-day acceptance + 60 s (FSDS accepted is minute-rounded), else 06:00 ET next SEC business day'},
           'planted_future': {'key': {'adsh': '__planted__', 'tag': '__planted__', 'version': '__planted__', 'ddate': '2099-01-01', 'qtrs': 0, 'uom': '__planted__'}},
           'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['replay']})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
