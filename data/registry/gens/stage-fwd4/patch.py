#!/usr/bin/env python3
"""stage-fwd4: frontier.kind "schedule" -> "forward_schedule" on two of the four tables whose rows are dated ahead of the build (quantum-navigator
1d4bb1ec): with "schedule" store_door._plan and et_bounds cut event_time at the build frontier, so point refused and stream dropped them.
Rows stay gated by visible_at. No bytes change; those four build from a plain file, which keeps the source-mtime frontier. pit_universe_top1000_v1 and
alfred_vintages_v1 are in stage-fwdix: not before the store keeps forward schedules in its index (quantum-navigator 798401b4). Publish only
after quantum-navigator writes "group 1 is finished". Six tables with no refresh are
marked frozen (thread-quantum-data-7 43607462): text only. regime_label_intraday_v2 is new, byte for byte the entry quantum-reviewer
signed at 534ef111 (thread-quantum-data-18 3e5dea4d; in this publish per quantum-navigator 41b29878). options_oi_rank_pit_v1 and
options_oi_contract_daily_v1 name the 08:20 job, rank provenance gets two notes (thread-quantum-data-14 b0eecf63); replaces stage-oirank. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
N = ('treasury_auctions_pit_v1', 'quad_witching_v1')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for d in ds:
    if d['name'] in N: assert d['frontier']['kind'] == 'schedule', d['name']; d['frontier']['kind'] = 'forward_schedule'
Z = 'static: frozen one-off, no refresh'   # store_freshness.py exempts only texts that start static: (quantum-reviewer 397ab63e)
F = {'stock_spread_fill_daily_v1': Z + '; last date 2026-11-27, after it read stock_spread_daily_v2 with stock_spread_fwd_daily_v1',
     'letf_shares_monthly_v1': Z + '; last month start 2026-10-01', 'etf_dividends_proxyset': Z + '; last capture 2026-10-05, use /v3/reference/dividends',
     'av_transcript_features': Z + '; fetched 2026-10-23 and 10-24', 'related_companies': Z + '; one pull, 2026-10-05', 'option_nbbo_t91': Z + '; last date 2026-10-06'}
for d in ds:
    if d['name'] in F: assert d['frontier'] == {'kind': 'schedule'}, d['name']; d['frontier']['schedule'] = F[d['name']]
U = 'pdufa_calendar_pit_v1'; u = next(d for d in ds if d['name'] == U); assert 'stopped' not in u['provenance']['producer']
u['provenance']['producer'] += '. Source stopped: the Hugging Face CSV was last updated 2026-11-11 (checked 2026-12-27), so no FDA date from a filing after 2026-11-10 is here; the daily job reads the same file again'
J = 'Mon-Fri 08:20 America/New_York (CronJob quantum-feed/qd-oi-rank, first run 2026-12-28)'; RK, CT = 'options_oi_rank_pit_v1', 'options_oi_contract_daily_v1'
k = next(d for d in ds if d['name'] == RK); assert 'no timed refresh yet' in k['frontier']['schedule']; k['frontier']['schedule'] = J + ', after options_oi_contract_daily_v1'
k['provenance']['producer'] += (' A session is ranked once: contracts first seen in a market holiday\'s repeat capture are in options_oi_contract_daily_v1 and not ranked for that session.'
    ' Replay serves a session from its stored time, about 08:05 ET; the live build lands after 08:20 ET, so a live reader has it later than replay shows.')
c = next(d for d in ds if d['name'] == CT); assert c['frontier']['schedule'] == 'k8s CronJob massive/massive-options-oi-snapshot, weekdays 08:00 ET'
c['frontier']['schedule'] = 'store build ' + J + '; source captured weekdays 08:00 ET by massive/massive-options-oi-snapshot'
g, = json.load(open('/mnt/db/quantum/qf-data/asof/_stage/regime-intraday-1226/entries.json')); assert g['name'] not in old
assert Q.entry_sha256(g) == '1ae6d8772bdca14b0ee947431780057ffe69e33efe55c2a19e7a3337cb3f61c4'; ds.append(g)
rows = [(d['name'], Q.entry_sha256(d), 'changed' if d['name'] in old else 'new') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]
assert {r[0] for r in rows} == set(N) | set(F) | {U, RK, CT, g['name']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], (old.get(r[0]) or 'new')[:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation'])
