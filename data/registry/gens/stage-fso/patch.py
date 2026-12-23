#!/usr/bin/env python3
"""stage-fso (on 1264f7cd0140): benzinga_news_headlines_firstseen_v1 revisions.outages 2026-12-07..2026-12-22 — served at visible_at
for that window (quantum-navigator ruling 8e239508 via quantum-data 28ccacc9): captures were on disk within ~22 s, only the daily
store build was late. Rows built from now keep the build floor; qd-firstseen builds every 15 min (quantum-feed 7e5221841). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('1264f7cd0140'), live['generation']
ds = live['datasets']; e = {d['name']: d for d in ds}['benzinga_news_headlines_firstseen_v1']
assert 'outages' not in (e.get('revisions') or {})
e['revisions'] = dict(e.get('revisions') or {}, outages=[{"from": "2026-12-07", "to": "2026-12-22", "why":
    "store built only by qd-asof-catalog daily 07:10 ET; captures on disk within ~22 s (landed_at-captured_at), door served at the next "
    "daily build (NVDA median 3.6 h, max 27 h); qd-firstseen every 15 min from 12-22 20:34 ET (quantum-feed 7e5221841)"}])
al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'])
