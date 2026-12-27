#!/usr/bin/env python3
"""stage-fwd4: frontier.kind "schedule" -> "forward_schedule" on the four tables whose rows are dated ahead of the build (quantum-navigator
1d4bb1ec): with "schedule" store_door._plan and et_bounds cut event_time at the build frontier, so point refused and stream dropped them.
Rows stay gated by visible_at. No bytes change; those four build from a plain file, which keeps the source-mtime frontier. Publish only
after quantum-navigator writes "group 1 is finished". Six tables with no refresh are
marked frozen (thread-quantum-data-7 43607462): text only. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
N = ('treasury_auctions_pit_v1', 'quad_witching_v1', 'pit_universe_top1000_v1', 'alfred_vintages_v1')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
for d in ds:
    if d['name'] in N: assert d['frontier']['kind'] == 'schedule', d['name']; d['frontier']['kind'] = 'forward_schedule'
Z = 'none (frozen one-off)'
F = {'stock_spread_fill_daily_v1': Z + '; last date 2026-11-27, after it read stock_spread_daily_v2 with stock_spread_fwd_daily_v1',
     'letf_shares_monthly_v1': Z + '; last month start 2026-10-01', 'etf_dividends_proxyset': Z + '; last capture 2026-10-05, use /v3/reference/dividends',
     'av_transcript_features': Z + '; fetched 2026-10-23 and 10-24', 'related_companies': Z + '; one pull, 2026-10-05', 'option_nbbo_t91': Z + '; last date 2026-10-06'}
for d in ds:
    if d['name'] in F: assert d['frontier'] == {'kind': 'schedule'}, d['name']; d['frontier']['schedule'] = F[d['name']]
U = 'pdufa_calendar_pit_v1'; u = next(d for d in ds if d['name'] == U); assert 'stopped' not in u['provenance']['producer']
u['provenance']['producer'] += '. Source stopped: the Hugging Face CSV was last updated 2026-11-11 (checked 2026-12-27), so no FDA date from a filing after 2026-11-10 is here; the daily job reads the same file again'
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == set(N) | set(F) | {U}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation'])
