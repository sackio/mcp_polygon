#!/usr/bin/env python3
"""stage-levsp: (1) levinv_etfs_asof_v1 reclassified provenance.kind computed -> fact + stamping.stamp_trusted, and extended
through 2026-10 month-ends; (2) levinv_etfs_splice_v1 NEW, one id over asof_v1 (< 2026-11-16) and levinv_etfs_pit (>= then).
quantum-navigator 4f96253f (exception to its 12-08 computed-floor rule), quantum-reviewer c517fdc1 (basis 8189a6f, C1-C4 stand,
visibility as signed: month-end D visible at the 1st of the next month 00:00 ET), thread-quantum-navigator-5 431ba9b0. plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'levinv_etfs_splice_v1' not in old
by = {d['name']: d for d in ds}
a = by['levinv_etfs_asof_v1']
assert a['provenance']['kind'] == 'computed' and not a['stamping'].get('stamp_trusted')
a['stamping'] = {**a['stamping'], 'stamp_trusted': True}
a['provenance'] = {'kind': 'fact', 'producer': (
    'data/registry/builders/levinv_etfs_asof.py on Massive /v3/reference/tickers?date=D (ETF/ETN/ETV/ETS, active true+false): '
    'each row is the vendor\'s dated answer for D, filtered by a same-row name regex (levinv_class.hit on the name returned for '
    'D). Month-ends 2016-10..2025-10 (built 11-28) + 2025-11..2026-10 (built 12-20, Job massive-levinv-asof-ext). FACT + '
    'stamp_trusted (quantum-navigator 4f96253f exception to the 12-08 computed-floor rule; quantum-reviewer c517fdc1 on its '
    '8189a6f basis; massive ASK 80c9c5e7): no survivorship, measured: TVIX (2019-06-28) and XIV (2017-06-30) come back active '
    'on their D; live match exact: active rows == levinv_etfs_pit live rows on 2026-11-16/17/20/25 (788 on 11-20, 800 on 11-25). '
    'Visible at the monthly period close (month-end D -> the 1st of the next month 00:00 ET), never at the capture time.')}
s = copy.deepcopy(by['levinv_etfs_pit'])
s.update(name='levinv_etfs_splice_v1', owner='massive',
         schema={'date': 'timestamp[ns]', 'ticker': 'string', 'name': 'string', 'type': 'string', 'active': 'bool', 'class': 'string',
                 'is_etf': 'bool', 'source': 'string', 'origin': 'string', 'available_at': 'timestamp_ns_utc',
                 'inputs_visible_at': 'timestamp_ns_utc'},
         key=['date', 'ticker', 'available_at'], event_time_col='date',
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['date', 'ticker']},
         frontier={'kind': 'schedule', 'schedule': 'daily (weekdays) after the levinv_etfs_pit store build: builders/levinv_etfs_splice.py'},
         revisions={'class': 'versioned', 'from': '2026-11-16'}, pit_from='2016-10-31',
         provenance={'kind': 'derived_asof', 'inputs': ['levinv_etfs_asof_v1', 'levinv_etfs_pit'], 'producer': (
             'data/registry/builders/levinv_etfs_splice.py: date < 2026-11-16 = levinv_etfs_asof_v1 rows (origin asof_v1), '
             'available_at = their signed monthly period close; date >= 2026-11-16 = every levinv_etfs_pit version from its versions '
             'store (origin pit), available_at = that store\'s visible_at. Copied, never recomputed. Membership as of D = rows of the '
             'latest snapshot date on or before D. Gaps: monthly snapshots before 2026-11-16 (a fund listed mid-month is absent until '
             'the next month-end, up to ~1 month late); pit is weekday-daily and active-only (active True); asof_v1 includes ETS '
             'and delisting-day rows (active False); pit widens to ETS from its next capture (C4).')},
         planted_future={'key': {'date': '2099-01-01T00:00:00Z', 'ticker': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/levinv_etfs_splice_v1'})
s.pop('value_kind', None)
ds.append(s); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
