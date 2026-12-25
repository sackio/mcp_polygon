#!/usr/bin/env python3
"""stage-haltscov: add us_halts_coverage_v1 (owner quantum-data; Ben accepted it 12-25, ask quantum-navigator/a0df; publish cleared by
quantum-navigator be333a6a). The spans in which our own capture was reading Nasdaq's trade-halts RSS, from 2026-12-14.
revisions.from = 2026-12-28, the first weekday CronJob qd-halts-coverage rebuilds file and store through the session: earlier rows are
served at their own available_at (closing poll's fetch time + its round trip, from poll.log); later rows keep the logged build floor.
No other entry changes. Re-run on whatever registry is live (BASE env overrides). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = json.load(open(f'{G}/entry.json')); assert e['name'] not in old, e['name']
ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
