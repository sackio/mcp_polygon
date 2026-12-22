#!/usr/bin/env python3
"""stage-vf (on stage-fo 478e4907a6a9), plan:P20:
1. vx_futures_daily_pit_v1 producer text: live capture from the daily refresh (quantum-data f2983bcf, navigator-2 fa927eec). Builder
   builders/vx_futures_daily_pit_v1.py (sackio/mcp_polygon@ffe3a25): rows first written by CronJob massive-vx-futures-daily (fetched_at >=
   2026-12-22 22:00Z, from run massive-vx-futures-daily-m1) are available at fetched_at, basis captured | fetched_late; the 60,371 earlier
   rows keep trade_date 17:00 ET, basis backfill. Schema and stamping unchanged.
2. factor_fund_pit_v1 (quantum-data f2983bcf): basis median_dv63_monthend -> median_dv63_monthend_daypanel; inputs dollar_volume_rank_pit_v1
   -> stock_day_aggs_unadj_pit_v1."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('478e4907a6a9'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
vx = next(d for d in ds if d['name'] == 'vx_futures_daily_pit_v1')
vx['provenance']['producer'] += (
    ' Live capture from 2026-12-22 (quantum-data f2983bcf): CronJob massive-vx-futures-daily (08:35 and 18:35 ET Mon-Sat: '
    'vx_futures_refresh -> vx_futures_archive --tail -> this builder, append-only, a stored row keeps its fetched_at) stamps a row it '
    'first writes (fetched_at >= 2026-12-22 22:00Z) available_at = fetched_at, available_basis captured when within a day of trade_date '
    '17:00 ET, else fetched_late (the first run\'s catch-up rows, trade_date 2026-10-28..12-19); so a replay never sees a settle before '
    'live did. The 60,371 earlier rows keep trade_date 17:00 ET, basis backfill.')
ff = next(d for d in ds if d['name'] == 'factor_fund_pit_v1')
p = ff['provenance']
assert 'dollar_volume_rank_pit_v1' in p['inputs']
p['inputs'] = ['ticker_sector_pit_v1', 'levinv_map_pit_v1', 'stock_day_aggs_unadj_pit_v1']
p['producer'] = (p['producer'].replace('the 63 dollar_volume_rank_pit_v1 sessions ending there (a session absent from dvr counts 0)',
                 'the 63 sessions ending there, from the stock_day_aggs_unadj_pit_v1 day panel (a session with no bar counts 0)')
                 .replace('basis median_dv63_monthend |', 'basis median_dv63_monthend_daypanel |'))
assert 'dollar_volume_rank' not in p['producer'] and 'daypanel' in p['producer'], p['producer']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
