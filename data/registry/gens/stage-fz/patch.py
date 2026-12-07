#!/usr/bin/env python3
"""Signed gen (12-07): fundamentals_asfiled_v1 stamping.stamp_trusted (quantum-data p18c/p18k/p18m; builder quantum-feed@f308da1a9,
tests/asof/test_fundamentals_asfiled_pit.py 6 passed). History is visible at EDGAR dissemination, not at the 2026-11-28 landing.
Usage: QF_PIPELINE=<pipeline> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = {d['name']: d for d in ds}['fundamentals_asfiled_v1']
e['stamping']['stamp_trusted'] = True
e['provenance']['producer'] = ('quantum-feed crates/qf-data/pipeline/refdata-scripts/fundamentals_asfiled.py @f308da1a9 (CronJob qd-asfiled-weekly Fri 21:00 ET); '
    'SEC XBRL companyfacts first-filed values; owner quantum-data. available_at_utc (stamp_trusted, MODELLED for history): rows with avail_source=acceptance '
    'accepted before the first landing 2026-11-28 06:16Z are visible at EDGAR dissemination = acceptanceDateTime if before 17:30 ET on an SEC business day '
    '(weekdays minus US federal holidays), else the next SEC business day 06:00 ET; every other row (later acceptances, filed_date_eod, superseded) at '
    'max(knowable, landed). Each value is stamped at the acceptance of the accession that carried it; derived _q/_ttm use only accessions accepted by then; '
    'restated comparatives and amendments never inherit an earlier acceptance (test_fundamentals_asfiled_pit.py).')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
