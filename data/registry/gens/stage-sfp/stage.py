#!/usr/bin/env python3
"""Stage gen sfp (12-07): NEW us_equity_rth_sessions_v1 + us_equity_session_phases_v1 (quantum-navigator d8dadf93/0f28c0f7) + alpaca_assets_daily, iborrowdesk_daily_v1 shortable lanes (navigator-8 e06e0d87/c32fa3c6). Was: gen sp5b (12-07): sp500_membership_pit_v1 key effective_date. Was: gen sp5 (12-07): NEW sp500_membership_pit_v1. Was: gen cr2 (12-07): benzinga_consensus_ratings_v1 pit_from 2026-12-06 (ET date of first capture). Was: gen cr (12-07): NEW benzinga_consensus_ratings_v1 (navigator 0b570539). Was: gen tsy (12-07): NEW vix3m/vix9d_daily_cboe, treasury_auctions_pit_v1 (quantum-data da2a4ba7). Was: gen fa (12-06): NEW fundamentals_asfiled_v1 (quantum-data 94a6412f). Was: gen bzb (12-06): benzinga ratings vintages replay, sec_8k_item101_v2 + sentiment_daily registered, headlines first-seen lane (navigator 51d659af/55039072). Was: gen tsp (12-06): NEW tick_size_pilot_v1 (quantum-data f2930e11). Was: gen mcap (12-06): NEW mcap_daily_pit_v1 (quantum-data 802d6a4d; schema quantum-feed 7f858557b adds exclude). Was: gen srv3 (12-06): batch-2b benzinga_earnings_vintages_v1 mode/storage via the serving loop. Was: gen srv2 (12-06): batch-2a versions tables -> mode/storage on 8 entries via the serving loop. Was: gen adj (12-06): stock_day_aggs_adj becomes mode derived {split_adjust, unadj_pit_v1, split_factors_pit_v1}. Was: stage gen pg (12-06): pf2 (5 restated, earnings_full first_seen gate) + p8i (earnings_calendar key, cik_ticker_map pit_from) + vintages landed_at; carries live aliases. Was: stage gen pu (12-05): NEW macro_release_calendar_pit_v1 (quantum-data, thread-quantum-navigator-1 plan P8).
Builds a scratch registry from copies of catalog/meta/asof with this dir's overlays, then a TARGETED gen
(live entries untouched; only the overlay names taken from the scratch build). Writes registry_v0.json and
entries_to_sign.tsv here. Usage: stage.py SCRATCH_DIR"""
import json, os, shutil, subprocess, sys
R = '/mnt/nas/data/code/forks/mcp_polygon/data/registry'; G = R + '/gens/stage-sfp'; S = sys.argv[1]
sys.path.insert(0, os.environ.get('QF_PIPELINE', '/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline'))   # needs >= 9f4ec8f93 (aliases)
from qfdata.asof import registry as Q
os.makedirs(S, exist_ok=True)
for f in ('catalog.json', 'meta.json', 'asof_v0.json', 'aliases.json'):
    shutil.copy(f'{R}/{f}', f'{S}/{f}')
shutil.copy(f'{R}/registry_v0.py', f'{S}/registry_v0.py')   # derived entries skip the serving loop; cp to R on publish
ov = json.load(open(f'{G}/overlays.json'))
NEW = []
a = json.load(open(f'{S}/asof_v0.json')); a['datasets'].update(ov)
json.dump(a, open(f'{S}/asof_v0.json', 'w'), indent=1)
subprocess.run([sys.executable, f'{R}/capture_entries.py', '--out', S], check=True, stdout=subprocess.DEVNULL)
subprocess.run([sys.executable, f'{S}/registry_v0.py', '--out', f'{S}/registry_v0.json', '--captures', f'{S}/capture_v0.json', '--qf', os.environ.get('QF_ROOT', '/mnt/nas/data/code/quantum-feed')], check=True)
st = {d['name']: d for d in json.load(open(f'{S}/registry_v0.json'))['datasets']}
live = json.load(open(f'{R}/registry_v0.json'))
names = list(ov) + NEW
miss = [n for n in names if n not in st]
if miss:
    sys.exit(f'not exported by scratch build: {miss} (see {S}/registry_v0_excluded.tsv)')
ds = [d for d in live['datasets'] if d['name'] not in names] + [st[n] for n in names]
ds.sort(key=lambda d: d['name'])
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al) if al else Q.generation(ds), 'datasets': ds, **({'aliases': al} if al else {})}
Q.validate(out)
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    old = {d['name'] for d in live['datasets']}
    for n in names:
        fh.write(f"{n}\t{Q.entry_sha256(st[n])}\t{'changed' if n in old else 'new'}\n")
print('gen', out['generation'], 'datasets', len(ds), 'live', len(live['datasets']))
print(open(f'{G}/entries_to_sign.tsv').read())
