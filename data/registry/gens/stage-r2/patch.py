#!/usr/bin/env python3
"""Signed gen (12-07, reviewer conditions p18 549ffdf / p19 cb33998): provenance of mcap_daily_pit_v1 and ratios_pit_v1 moves to the
builder shas that implement the signed params (quantum-feed master c7faa9de4, merged not rebased): mcap @a7fbad8fe (float bounds),
ratios @b713e1438 (denominator floors + SI/float cap). r2 stores (job qd-r2-chain-b-1207) are promoted by quantum-data INTO the
canonical locations after sign, so storage paths do not change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in json.load(open(f'{R}/registry_v0.json'))['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
m = by['mcap_daily_pit_v1']['provenance']; assert '@7f858557b' in m['producer']
m['producer'] = m['producer'].replace('@7f858557b', '@a7fbad8fe') + (' Float bounds from params (float_min_ratio, float_max_ratio): float_shares_est '
    'withheld outside [min, max] x shares, float_flag below_min_ratio | exceeds_shares (filer unit errors in dei:EntityPublicFloat); refuses '
    'without the params. r2 build qd-r2-chain-b-1207: 63,245 below_min_ratio, 228,418 exceeds_shares.')
r = by['ratios_pit_v1']['provenance']; assert '@47b815156' in r['producer']
r['producer'] = r['producer'].replace('@47b815156', '@b713e1438') + (' Share-count denominators floored at max(params.min_denominator_shares, '
    'params.min_denominator_frac_of_shares x shares): short_interest_pct_float NaN below the floor or above params.max_short_interest_pct_float; '
    'eps_ttm / eps_ttm_ya NaN below the floor (so eps_growth). r2 build: eps_ttm 120,338, eps_ttm_ya 120,596, si floor 9,184, si cap 24,751 NaN.')
for _n in ('mcap_daily_pit_v1', 'ratios_pit_v1'): by[_n]['frontier']['schedule'] = 'Mon-Fri 08:45 America/New_York'   # chained CronJob 07:45 ET (quantum-data f4237146): mcap source -> build_versions mcap -> ratios_pit -> build_versions ratios; store lands ~08:30. 07:40 was the source write only; no job rebuilt either store
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
