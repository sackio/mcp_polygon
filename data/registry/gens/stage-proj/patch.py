#!/usr/bin/env python3
"""stage-proj: build_versions will project each built versions.parquet to its entry's schema (quantum-feed@af6b9838f,
quantum-reviewer 375bc031). Columns the stores serve today that are meant to be served are added to the schema, with the
type read from the live versions.parquet. Left out on purpose (dropped at the next rebuild): constant or internal provenance
(src_version on mcap_daily_pit_v1, regime_atlas_codes_fwdlog_v1, symphony_market_core_v1; capture_path on congress_trades_v2;
src_seq on dod_contract_announcements_v2, which already serves seq) and all-null 'ticker' columns of type null on
btc_halving_v1 and quad_witching_v1 (stamping artifacts). Staged on stage-sel (BASE). quantum-data ASSIGN 3c5f4484, massive/p11d. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
S = 'string'
ADD = {
 'alpaca_assets_daily': {'margin_requirement_long': S, 'margin_requirement_short': S, 'attributes': S, 'id': S,
                         'min_order_size': S, 'min_trade_increment': S, 'price_increment': S},
 'benzinga_news_headlines_v2_intraday': {'ticker': S},
 'congress_trades_v2': {'public_at': 'timestamp_ns_utc'},
 'eia_weekly_consensus_snapshots': {'pending': 'bool'},
 'tick_size_pilot_v1': {'src_version': 'int16'},
 'options_oi_contract_daily_v1': {'day_close': 'float64'},
 'total_returns_daily_v1': {'prev_ticker': S, 'gap_rule': S},
}
for n, cols in ADD.items():
    e = E[n]; assert not set(cols) & set(e['schema']), n
    e['schema'] = {**e['schema'], **cols}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
