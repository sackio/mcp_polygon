#!/usr/bin/env python3
"""stage-fb: alias asof:NEWSSENTIMENT:finbert_score -> news_finbert_v1.score (latest released row per ticker as of the bar).
benzinga_news_sentiment_daily retired (Ben 12-11 22:09Z); the evolver compiler (tools 0b30f1a) emits finbert_score for the
tone words. thread-quantum-navigator-1 ASK 12-15 16:19Z. Serving-only: no entry changes. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
K = 'asof:NEWSSENTIMENT:finbert_score'; assert K not in al
assert any(d['name'] == 'news_finbert_v1' and 'score' in d['schema'] for d in ds)
al[K] = {'dataset': 'news_finbert_v1', 'col': 'score', 'event_col': None, 'ticker_col': 'ticker'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
