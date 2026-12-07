#!/usr/bin/env python3
"""Stage gen mw (12-07): replace entity_col null with market_wide: true on stored market-wide entries (main 02:47Z,
navigator-9 2546a1c1); symphony_market_v1 -> entity_col "id" (several series per date). econ_numbers_benzinga_v1 carries
market_wide_reason (its tickers column names symbols in the headline; the value is a macro print). Plus stamping.stamp_trusted on the 4 TRUST entries (quantum-feed 010a8e934; moves their entry hashes, none licensed).
Usage: QF_PIPELINE=<qf with market_wide in registry_v0.schema.json> fill.py ; then gens/check_entity.py on the output."""
import json, os, sys, subprocess
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ID = {'symphony_market_v1': 'id'}
WHY = {'econ_numbers_benzinga_v1': 'macro economic print; tickers lists symbols named in the headline, not the subject of the value'}
TRUST = ('iborrowdesk_daily_v1',)   # navigator 8223b18b; signed quantum-reviewer@d412953. REFUSED there: sec_filing_events_v2 (current-metadata cols), sessions/phases (Carter known_at) -> restage after fixes
a = json.load(open(f'{R}/asof_v0.json'))
for d in live['datasets']:
    if d['name'] in TRUST and not os.environ.get('MW_ONLY'):
        d['stamping']['stamp_trusted'] = True
        if d['name'] in a['datasets']: a['datasets'][d['name']].setdefault('stamping', {})['stamp_trusted'] = True
json.dump(a, open(f'{R}/asof_v0.json.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(f'{R}/asof_v0.json.tmp', f'{R}/asof_v0.json')
for d in live['datasets']:
    if not d.get('storage') or d.get('entity_col', 0) is not None: continue
    n = d['name']; d.pop('entity_col')
    if n in ID: d['entity_col'] = ID[n]
    else:
        d['market_wide'] = True
        if n in WHY: d['market_wide_reason'] = WHY[n]
# universe aliases (navigator-9 386f25fb, main 03:06Z): only names with a PIT membership store here
sp = next(d for d in live['datasets'] if d['name'] == 'sp500_membership_pit_v1')
sp['entity_col'] = 'ticker'; sp['value_kind'] = {'member': 'number'}
for nm in ('SPY', 'tkr:I:SPX', 'grp:sp500', 'SP500', 'S&P 500'):
    live.setdefault('aliases', {})[f'universe:{nm}'] = {'dataset': 'sp500_membership_pit_v1', 'col': 'member', 'filter': {'index': 'sp500'}}
live['aliases']['screen:day_bars'] = {'dataset': 'stock_day_aggs_unadj_pit_v1', 'col': 'o,h,l,c,v'}   # navigator-9 cd84170b
live['aliases']['screen:size'] = {'dataset': 'mcap_daily_pit_v1', 'col': 'mcap,float_shares_est,public_float_usd'}
me = next(d for d in live['datasets'] if d['name'] == 'mind_events_v1')   # archive backfill 12-07: stream_seq contiguous 11-12..12-06, 11-11 partial
me['pit_from'] = '2026-11-12' if not os.environ.get('MW_ONLY') else me['pit_from']   # MW_ONLY: unsigned serving fields only
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
moved = [d['name'] for d in live['datasets'] if Q.entry_sha256(d) != old[d['name']]]
print('gen', out['generation'], 'entry hash moved', moved)
sys.exit(subprocess.run([sys.executable, f'{R}/gens/check_entity.py', f'{G}/registry_v0.json']).returncode)
