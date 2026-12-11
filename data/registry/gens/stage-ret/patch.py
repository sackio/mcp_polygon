#!/usr/bin/env python3
"""stage-ret: registry `retired` (serving field, quantum-feed retired commit) on the two entries qf-data retired from the as-of catalog
(build_versions.RETIRED), so every as-of read refuses them instead of serving the frozen store (quantum-navigator ASSIGN 12-11 22:06Z):
  benzinga_news_sentiment_daily  retired 12-10: library surface over benzinga news (qf-library lm_counts; engine news publisher)
  stock_day_aggs_unadj           retired 12-11: one-off Track C prototype store; served lane is stock_day_aggs_unadj_pit_v1
Its 4 asof:NEWSSENTIMENT:* aliases stay: they resolve to the retired entry, which refuses. No entry_sha256 moves. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
RET = {'benzinga_news_sentiment_daily': {'reason': 'a daily aggregate over benzinga news is a library surface (qf-library lm_counts, one definition), not a store; the frozen store ends 2026-12-08', 'since': '2026-12-10', 'replacement': 'qf-library lm_counts over /benzinga/v2/news records (engine news publisher)'},
       'stock_day_aggs_unadj': {'reason': 'one-off Track C R0/R5 door prototype (103,776 rows, built by hand 11-21, never scheduled; store ends ~2026-11-20)', 'since': '2026-12-11', 'replacement': 'stock_day_aggs_unadj_pit_v1 via the door /v2/aggs/grouped/locale/us/market/stocks/{date}?adjusted=false'}}
for d in ds:
    if d['name'] in RET: d['retired'] = RET[d['name']]
assert sum('retired' in d for d in ds) == len(RET)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
