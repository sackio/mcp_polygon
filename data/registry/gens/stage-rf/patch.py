#!/usr/bin/env python3
"""Signed gen (12-07, quantum-navigator 0a1e3865 ASSIGN): ratios_pit_v1 params gain share-count denominator floors and a
plausibility bound (params are signed, like max_filing_age_days). Builder contract (quantum-feed refdata-scripts/ratios_pit.py):
  floor = max(min_denominator_shares, min_denominator_frac_of_shares * shares)   (shares = entity shares on the mcap row)
  short_interest_pct_float = NaN where float_shares_est < floor; NaN where > max_short_interest_pct_float
  eps_ttm (and eps_ttm_ya, so eps_growth) = NaN where diluted_wavg_shares < floor (year-ago row: its own shares)
  each NaN'd count printed. RED 12-07: 81,012 rows SI/float > 1, max 1.16e8 (BKD float_shares_est 0.19 vs shares 237.7M).
  GREEN: 0 rows short_interest_pct_float > max_short_interest_pct_float.
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
by['ratios_pit_v1']['params'].update({'min_denominator_shares': 10000, 'min_denominator_frac_of_shares': 0.02,
                                      'max_short_interest_pct_float': 1.5})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation'], by['ratios_pit_v1']['params']); print(open(f'{G}/entries_to_sign.tsv').read())
