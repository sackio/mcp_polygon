#!/usr/bin/env python3
"""stage-iborrow: iborrowdesk_daily_v1 serves rows pulled late from the time we pulled them (captured_col pulled_at, revisions.backfill_at_capture)
and names the pull gap in provenance (thread-quantum-data-22 b49814e6; rule: quantum-navigator 0a8d6481 as relayed there).
Publish only after quantum-reviewer signs the entry and quantum-navigator says so. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'iborrowdesk_daily_v1'
GAP = ('. GAP: our pull failed 2026-12-06 to 2026-12-18. Trade dates 12-07 to 12-18 have no row before 2026-12-19 23:46Z, and 11-30 to 12-04 were only '
       'partly held before then (855, 856, 505, 312 and 125 tickers of about 1,000). Each nightly pull also covers only part of the tickers. A missing row '
       'means we had not pulled it, never that nothing was available to borrow.')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
e, = [d for d in ds if d['name'] == N]
assert e['stamping']['captured_col'] == 'first_seen_at' and e['revisions'] == {'class': 'immutable', 'from': '2026-12-13'} and 'GAP' not in e['provenance']['producer']
e['stamping']['captured_col'] = 'pulled_at'; e['revisions']['backfill_at_capture'] = True; e['provenance']['producer'] += GAP
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert [r[0] for r in rows] == [N]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(old[N], '->', rows[0][1]); print('gen', live['generation'][:12], '->', out['generation'])
