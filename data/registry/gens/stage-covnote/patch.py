#!/usr/bin/env python3
"""stage-covnote: coverage_note (unsigned serving field) on historical_caps and mcap_daily_pit_v1 (quantum-data ef5f7845, quantum-data/p2zs).
DO NOT PUBLISH until store-data, publisher-replay-s5 and the shared quantum-feed checkout all run e762fd607 or later: older code refuses the
whole registry on this field (2ea48d5b1 lacks it, checked 2026-12-27). QF_PIPELINE = e762fd607 or later. BASE env = registry to apply on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
NOTE = {
 'historical_caps': 'survivor-biased: few delisted names have a cap (2% in 2014, 21% in 2025, against about 60% of survivors, as measured 2026-12-23); do not pick stocks from it; use mcap_daily_pit_v1',
 'mcap_daily_pit_v1': 'delisted common stocks are covered less than survivors: 12.7% of delisted ticker-months in 2010, 32.0% in 2011, about 50-56% in 2012-2016, 75-90% from 2017; survivors 89.7% over all years'}
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; n = 0
for d in ds:
    if d['name'] in NOTE: d['coverage_note'] = NOTE[d['name']]; n += 1
assert n == 2 and all(Q.entry_sha256(d) == old[d['name']] for d in ds), 'a signed hash moved'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n')
print('gen', live['generation'][:12], '->', out['generation'], 'no signed hash moved')
