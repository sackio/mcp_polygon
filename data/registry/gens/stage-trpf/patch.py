#!/usr/bin/env python3
"""stage-trpf: total_returns_daily_v1 pit_from null -> 2003-09-10, its first session. Every point read was refused before_pit_from
(rule 12, "the entry has no pit_from"): quantum-data ASSIGN 2026-12-22 (SPY, as_of 2026-12-18 14:29:59Z, lookback 370), for
quantum-navigator's ETF rotation study (Ben #quantum-navigator 12-21 21:45). Basis: each row is computed from closes, the ratio of
split factors (later changes cancel) and dividends ex on t; available_at = max(knowable_at 16:00 ET t, landed_at) with landed_at
seeded per navigator 11-27 18:13Z (landed.py). c_adj, volume_adj, split_factor leave the schema (quantum-reviewer REFUSED ad3641a, rule 3: split-basis levels
carry later splits). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = {d['name']: d for d in ds}['total_returns_daily_v1']
assert e.get('pit_from') is None
e['pit_from'] = '2003-09-10'
LEAK = ['c_adj', 'volume_adj', 'split_factor']   # quantum-reviewer REFUSED ad3641a rule 3: NVDA 2024-01-02 split_factor 0.1 shows
assert all(c in e['schema'] for c in LEAK)       # the 10:1 split ex 2024-06-10 early; split-basis levels carry later splits
e['schema'] = {k: v for k, v in e['schema'].items() if k not in LEAK}
e['provenance'] = {**e['provenance'], 'producer': e['provenance']['producer'] + (
    ': ret_px / ret_tr from adjusted-close ratios (later split-factor changes cancel) and dividends ex on t; available_at = '
    'max(knowable_at = 16:00 ET t, landed_at). c_adj, volume_adj and split_factor are in the build\'s split basis (they carry '
    'splits ex after t) and are NOT in the point-read schema; close and volume are unadjusted as of t (re-based to splits ex '
    '<= t, c_adj[t] would equal close[t]). The store serves the columns of its built versions.parquet, not this schema '
    '(store_door.contract), so its versions.parquet was rewritten without them (Job massive-tr-proj 2026-12-22, 50,487,897 rows); '
    'a rebuild of this store must drop them again before it is served.')}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
