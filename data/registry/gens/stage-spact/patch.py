#!/usr/bin/env python3
"""stage-spact (12-23, thread-quantum-navigator-2 7551a753, quantum-data 208ec1af, thread-quantum-navigator-1 09972653). plan:P20
1 sp500_membership_pit_v1: WPI -> ACT (2013-01-24) -> AGN (2015-06-15) carried, so Watson/Actavis/Allergan plc is a member 2012-03-05..2020-05-12;
  seed rows carry the CIK of 2003-10-01 instead of today's holder of the ticker.
2 ticker_renames_pit_v1: 43 reviewed S&P 500 renames at their exact date (builders/ticker_renames_reviewed.tsv, evidence per row, source 'reviewed').
3 econ_numbers_benzinga_v1: added column series_id. Files: gens/stage-spact/out."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
def add(n, t): p = E[n]['provenance']; assert 'stage-spact' not in p['producer']; p['producer'] += t
add('sp500_membership_pit_v1', " RESTATED 2026-12-23 (gens/stage-spact): WPI > ACT 2013-01-24 > AGN 2015-06-15 added to the rename list, so that member is held "
    "2012-03-05..2020-05-12 (it was missing); seed rows carry the CIK on 2003-10-01 (102 carried a later holder of the ticker, e.g. DIS, CI, ORCL), and 9 rename rows the CIK of the company taking the ticker. Inside the Wikipedia "
    "window 49 late changes moved earlier: a listed rename to its date (basis wiki+rename), a removal after trading stopped to the first session without "
    "a bar, visible at that close (basis wiki+lastbar); a late add stays at its edit, so a slot can be empty for weeks.")
add('ticker_renames_pit_v1', " Reviewed rows (source reviewed, builders/ticker_renames_reviewed.tsv, gens/stage-spact 2026-12-23): 43 S&P 500 renames at the exact "
    "date, known_at = effective 00:00 ET, each with its evidence; one replaces a cik row for the same old or new ticker within 62 days (month-end dated).")
e = E['econ_numbers_benzinga_v1']; assert 'series_id' not in e['schema']; e['schema']['series_id'] = 'string'
add('econ_numbers_benzinga_v1', ". series_id (gens/stage-spact 2026-12-23): one id per release where series splits by headline wording (SERIES_ID in the builder); "
    "otherwise equal to series. Added column, others unchanged. Vendor typos stay in actual (932 for 93.2, 55.300M for 55.3)")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
