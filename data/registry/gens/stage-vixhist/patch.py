#!/usr/bin/env python3
"""stage-vixhist (plan:P20, p1p0). History served at its own publication time instead of at our first capture. quantum-data faf4b3eb, thread-quantum-navigator-2 ad5d61af.
vix_daily_cboe: stamp_trusted, as vix3m/vix9d (stage-from3). Needs this stage's visible.py: a row dated on an exchange holiday (35 here) was
rolled back to the session before and showed at 00:01 of its own day; with bdays 0 it now waits for the next session's 21:45 ET (Cboe posts it the next morning). zq_fed_funds_futures_v1 and sp500_first_tradable_v1: computed -> fact with stamp_trusted; the
settlement is CME's and the first bar is the tape's, and both files already carry the publication time. eia_weekly_consensus: the builder models
a late release for the weeks the source gives none (builders/eia_weekly_consensus.py). No schema or key change.
Needs quantum-reviewer's signature and quantum-navigator's go. BASE env = registry to apply on."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; by = {d['name']: d for d in ds}
v, z, s, e = by['vix_daily_cboe'], by['zq_fed_funds_futures_v1'], by['sp500_first_tradable_v1'], by['eia_weekly_consensus']
for d in (v, z, s): assert 'stamp_trusted' not in d['stamping'], d['name']; d['stamping']['stamp_trusted'] = True
assert v['stamping']['release'] == {'calendar': 'XNYS', 'bdays': 0, 'at': '21:45:00'}   # its 35 exchange-holiday rows need the visible.py of this stage
v['provenance']['producer'] += ('. Cboe corrected four closes on 2026-12-07 (11-27 23.81 to 23.76, 11-30 21.96 to 21.85, 12-01 19.26 to 19.08, 12-02 18.38 to 18.21; the lows of 11-27 and 12-01 too): '
    'this table serves the corrected value from the evening of its own day. cboe_index_daily_pit_v1 (symbol VIX) serves each value from when it was first held.')
for d in (z, s): assert d['provenance']['kind'] == 'computed'; d['provenance']['kind'] = 'fact'
assert z['revisions']['from'] == '2024-12-19'; z['revisions']['from'] = '2026-12-19'   # first day fetched live; earlier rows keep their rule time (D+1 06:00 ET)
e['provenance']['producer'] += ('. MODELLED release for rows without releaseAt that we first held by 2026-12-07 00:05:47Z (every week before 2026-10-23, and gasoline to that date; later rows carry our own capture time): available_at = the Friday 17:00 ET after weekEnding, '
    'later than EIA\'s Wednesday (oil) and Thursday (gas) posting; one week more for weeks ending 2013-10-11, 2013-10-18, 2022-06-17, 2023-11-03 and 2025-12-19, which EIA posted late. '
    'Those values are as EIA served them on 2026-10-26, not first prints.')
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old.get(d['name'])]; assert {r[0] for r in rows} == {v['name'], z['name'], s['name'], e['name']}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
