#!/usr/bin/env python3
"""stage-alpfetch: revisions.from = 2026-12-28 on alpaca_assets_daily (quantum-navigator 5d18a483 12-25, plan:P20). The store had no
build until the next morning's 07:10 catalog, so the door served each /v2/assets fetch ~22h31m after fetched_utc (build lag). Alpaca
applied that list from the moment it answered, so the stored fetches before 2026-12-28 are served at their own visible_at
(= fetched_utc, < 1 min), door_basis backfill_rule. From 2026-12-28 CronJob qd-alpaca-assets-store builds the store at 08:55 ET,
15 min after the 08:40 fetch, and those rows keep the logged build floor (logged_build). No file or schema change. FROM env overrides
the date (the first weekday the 08:55 build runs)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
FROM = os.environ.get('FROM', '2026-12-28')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
rv = by['alpaca_assets_daily'].setdefault('revisions', {})
assert 'from' not in rv and not rv.get('backfill_floor'), rv
rv['from'] = FROM
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
