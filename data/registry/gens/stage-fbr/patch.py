#!/usr/bin/env python3
"""stage-fbr: first-build rule flags (quantum-feed@a6fed1b22, quantum-data atc 41920e50). A row visible between revisions.from and the
store's first logged build is served from when we held it. Base: stage-three. No file change; NEEDS the a6fed1b22 schema live first.
CAPTURED: the column holding our landing time. VISIBLE: visible_at is already at/after our landing.
FROM: `from` moved to our first capture, so published history before it is served at its own available time instead of our late fetch:
  options_oi_underlying_v2 first fetch 2026-12-18 (6,325,122 rule rows, dates from 2022-09); treasury_auctions_pit_v1 first pull
  2026-11-27 (11,207 rows from 1979); vx_futures_daily_pit_v1 live capture from 2026-12-22 (534 catch-up rows); sic_by_cik_pit_v1
  first logged build 2026-12-13 (landed_utc is a rule stamp back to 2003, not our landing: no flag).
benzinga guidance/ratings: landed_at is null on versions before 12-07, whose visible_at = captured_at + 900 s: VISIBLE, not CAPTURED.
plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
CAPTURED = {'benzinga_consensus_ratings_v1': 'landed_at', 'benzinga_earnings_vintages_v1': 'landed_at', 'benzinga_news_headlines_firstseen_v1': 'landed_at',
  'congress_trades_v2': 'captured_at', 'dividends_pit_v1': 'first_seen_utc', 'econ_numbers_benzinga_v1': 'captured_at',
  'eia_weekly_consensus_snapshots': 'captured_at', 'eps_ttm_asfiled_v1': 'landed_utc', 'fundamentals_asfiled_v1': 'landed_utc',
  'google_trends_pit': 'captured_at', 'ibkr_shortable_vintages': 'captured_at', 'mcap_daily_pit_v1': 'landed_utc',
  'options_oi_underlying_v2': 'fetched_at', 'sec_nt_live_v1': 'captured_at', 'short_interest_pit_v1': 'first_seen_utc',
  'ticker_details_pit_v1': 'fetched_at', 'treasury_auctions_pit_v1': 'first_seen_at', 'tsa_checkpoint_daily': 'captured_at',
  'us_economic_releases': 'captured_at', 'us_trading_halts': 'captured_at', 'vx_futures_daily_pit_v1': 'fetched_at',
  'zq_fed_funds_futures_v1': 'fetched_at'}
VISIBLE = ('cboe_index_daily_pit_v1', 'benzinga_guidance_vintages_v1', 'benzinga_ratings_vintages_v1')
FROM = {'options_oi_underlying_v2': '2026-12-18', 'treasury_auctions_pit_v1': '2026-11-27', 'vx_futures_daily_pit_v1': '2026-12-22',
        'sic_by_cik_pit_v1': '2026-12-13'}
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n, c in CAPTURED.items(): by[n]['stamping']['captured_col'] = c
for n in VISIBLE: by[n]['stamping']['visible_is_capture'] = True
for n, d in FROM.items(): by[n]['revisions']['from'] = d
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
