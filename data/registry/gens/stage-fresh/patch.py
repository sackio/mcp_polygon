#!/usr/bin/env python3
"""stage-fresh (on d49f1300ad94): frontier only, 5 entries (quantum-data 7aee333a, qd-tick store_freshness 3s). plan:P20
dividends_hist_v1: closed by design at ex-date 2026-10-31 (quantum-feed build_dividends_hist.py LAST_EX) -> gap dropped, schedule says closed.
model_artifacts_pit_v1: gains rows only on a tradedesk refit -> gap dropped (same shape as sec_exhibit21_pit_v1, stage-gap).
econ_release_calendar_v2_pit: 17 -> 367. A year's rows all become visible on Dec 1 of the year before (calendar_pit.py); gaps 365/365/365/366 in
  2021-2024; the 17 came from the 2025-26 rescheduled-window rows. +1 for the next-morning store build.
sp500_membership_pit_v1: 44 -> 93. Since 2016, 23 of 212 gaps between visible days exceed 44, max 91 (2024-12-23..2025-03-24). Schedule text: rebuilt
  by refresh_misc since 5fb4f14, no longer manual.
macro_surprise_alfred_v1: 5 -> 9. ICSA is weekly: since 2016, 329 gaps between release days are 6-8 days, max 8 outside the 2025 shutdown (27, 28)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('d49f1300ad94'), live['generation']
ds = live['datasets']; by = {d['name']: d for d in ds}
REGEN = 'rebuilt with the massive-registry-regen (07:04 America/New_York)'
P = {'dividends_hist_v1': (5, None, 'closed: ex-dates through 2026-10-31 only; newer ex-dates are in dividends_pit_v1'),
     'model_artifacts_pit_v1': (5, None, None),
     'econ_release_calendar_v2_pit': (17, 367, f'{REGEN}; a calendar year becomes visible on Dec 1 of the year before'),
     'sp500_membership_pit_v1': (44, 93, f'{REGEN}; new rows only on an index change'),
     'macro_surprise_alfred_v1': (5, 9, None)}
for n, (was, gap, sched) in P.items():
    f = dict(by[n]['frontier']); assert f.pop('expected_gap_days') == was, n
    if sched: f['schedule'] = sched
    if gap: f['expected_gap_days'] = gap
    by[n]['frontier'] = f
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
