#!/usr/bin/env python3
"""stage-reg1: register 5 catalog-only sources that held needs map to (quantum-data 493a7a69; needs map v3 / massive source map up-e5426109).
  cftc_cot_legacy, cftc_cot_disagg, cftc_cot_tff: key (cftc_contract_market_code, report_date_as_yyyy_mm_dd, futonly_or_combined), event
    report date (Tue as-of); available_at = report date + 3 d 15:30 ET (INFERRED: CFTC's normal Friday release), cadence daily
    (D+1 00:00 ET, navigator 11-18). RESIDUAL: a holiday-delayed release (Mon/Tue) is visible ~1 business day early. Latest vintage only
    -> revisions revisable.
  econ_calendar: key (release, event_at); a row is visible at its event_at (the release happening), never as an advance schedule.
  econ_release_calendar_v2_pit: key (event, release_date); visible at schedule_known_at. RESIDUAL: 32 rescheduled_window rows show the
    moved date before the move was announced.
Built from registry_v0.from_catalog (schema from catalog.json columns), then the overrides below. Patched onto the live gen. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); sys.path.insert(0, R)
import registry_v0 as RV
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); cat = {d['name']: d for d in json.load(open(f'{R}/catalog.json'))['datasets']}
COT = ['cftc_contract_market_code', 'report_date_as_yyyy_mm_dd', 'futonly_or_combined']
OV = {
 'cftc_cot_legacy': dict(key=COT, event_time_col='report_date_as_yyyy_mm_dd', pit_from='1986-01-15'),
 'cftc_cot_disagg': dict(key=COT, event_time_col='report_date_as_yyyy_mm_dd', pit_from='2006-06-13'),
 'cftc_cot_tff':    dict(key=COT, event_time_col='report_date_as_yyyy_mm_dd', pit_from='2006-06-13'),
 'econ_calendar': dict(key=['release', 'event_at'], event_time_col='event_at', pit_from='2020-01-03',
                       stamping={'asof_cadence': 'minute', 'avail_col': 'event_at'}),
 'econ_release_calendar_v2_pit': dict(key=['event', 'release_date'], event_time_col='release_date', pit_from='2003-01-16',
                       stamping={'asof_cadence': 'minute', 'avail_col': 'schedule_known_at'}),
}
for n, o in OV.items():
    assert n not in old, n
    e = RV.from_catalog(cat[n])
    if n.startswith('cftc'): o['stamping'] = {'asof_cadence': 'daily', 'avail_col': 'available_at'}
    e.update(o)
    e.update(revisions={'class': 'revisable'}, modes=['live', 'replay'], mode='reference', market_wide=True,
             stores=[{'store': 'longterm', 'retention_days': None}],
             storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{n}'},
             provenance={'kind': 'fact', 'producer': str(cat[n].get('builder') or cat[n].get('source') or '') + ' | ' + str(cat[n].get('traps') or '')[:400]},
             source={'endpoint': None, 'lane': None, 'class': 'third_party'},
             planted_future={'key': {k: ('__planted__' if 'date' not in k and k != 'event_at' else '2099-01-01') for k in e['key']}})
    ds.append(e)
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
