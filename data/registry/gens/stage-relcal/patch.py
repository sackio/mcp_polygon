#!/usr/bin/env python3
"""stage-relcal: provenance text of econ_release_calendar_v2_pit (dates FRED gives that are no release are out) and econ_calendar (BLS rows start 2025-01-03).
quantum-data 34b26a3c. Goes with the builder beside this file (-> builders/econ_release_calendar_v2.py), calendar_pit.py after it, one new capture. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
CAL = ('CPI, PPI, NFP: a past date is a day FRED first showed a new month of the series (CPIAUCSL, PPIACO, PAYEMS); GDP: a day real or nominal GDP changed. FRED release dates '
       'that are neither (yearly seasonal-factor revisions of CPI and PPI, corrections, BEA side tables) are left out since the 2026-12-29 build: 78 rows, 18 CPI, 16 PPI, 6 NFP, 38 GDP.')
OLD = 'History only from 2020-01 and sparse (source lists scheduled releases it knows; coverage per year uneven - check counts).'
NEW = ('Coverage differs by agency: Census from 2020-01-03, Federal Reserve from 2021-01-27, BLS (CPI, PPI, Employment Situation, JOLTS) only from 2025-01-03. No BLS row for 2020-2024 means '
       'not held, not no release: use econ_release_calendar_v2_pit or macro_release_calendar_pit_v1 for those.')
if __name__ == '__main__':
    live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
    old = {d['name']: Q.entry_sha256(d) for d in ds}
    for d in ds:
        p = d.get('provenance') or {}
        if d['name'] == 'econ_release_calendar_v2_pit': assert CAL not in p['producer'] and '2018-19 lapse; 32 rows)' in p['producer']; p['producer'] = p['producer'].replace('2018-19 lapse; 32 rows)', '2018-19 lapse; 29 rows)') + ' ' + CAL
        if d['name'] == 'econ_calendar': assert OLD in p['producer']; p['producer'] = p['producer'].replace(OLD, NEW)
    rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {'econ_release_calendar_v2_pit', 'econ_calendar'}
    out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
    Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
    open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
    print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
