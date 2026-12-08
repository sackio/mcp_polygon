#!/usr/bin/env python3
"""Signed gen (12-08, book taxonomy, Ben #quantum-navigator 15:26Z; massive/p0iu): fundamentals_pit_v1 pit_from 2015-01-10.
quantum-reviewer@689fc1f refused it in stage-pf4 (3,214 rows available before EDGAR dissemination). quantum-data fixed the builder
(quantum-feed@83859be06: available_at_utc = max(dissemination(accepted_at_utc), landed_at) on the SEC business-day calendar) and
corrected the live file in place 12-08 17:23Z: 3,351 rows restamped of 365,464. MEASURED here after: first available_at_utc
2015-01-10T12:45Z; 0 rows with available_at_utc < accepted_at_utc; 0 null. The same pass appended 7 columns from fundamentals_asfiled_v1
(navigator 16:30Z): stockholders_equity, income_tax_ttm/_method/_concept, interest_expense_ttm/_method/_concept -> added to schema
(appended, existing columns unchanged). Note: 159 rows (10-Q 122, 10-K 32) carry period_end after available_at_utc (XBRL period
label, e.g. ABXA 10-Q accepted 2021-05-10 with period_end 2021-12-31): a label fault, not look-ahead (available >= accepted). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
d = by['fundamentals_pit_v1']; assert d.get('pit_from') is None
d['pit_from'] = '2015-01-10'
if 'replay' not in d['modes']: d['modes'] = d['modes'] + ['replay']
for c, t in [('stockholders_equity', 'float64'), ('income_tax_ttm', 'float64'), ('income_tax_method', 'string'), ('income_tax_concept', 'string'),
             ('interest_expense_ttm', 'float64'), ('interest_expense_method', 'string'), ('interest_expense_concept', 'string')]:
    assert c not in d['schema']; d['schema'][c] = t
d['provenance'] = {'kind': 'computed', 'producer': 'quantum-feed crates/qf-data/pipeline/refdata-scripts/fundamentals_pit.py (quantum-feed@83859be06): available_at_utc = max(EDGAR dissemination of accepted_at_utc on the SEC business-day calendar, landed_at); live file corrected in place 2026-12-08 17:23Z (3,351 rows)'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
