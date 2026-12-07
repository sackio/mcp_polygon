#!/usr/bin/env python3
"""Signed gen (12-07, quantum-data p18c cbf7df55): benzinga_news_sentiment_daily serves history as stamp_trusted
(available_at = 23:59 ET of date_et; every contributing article published_at <= it; Benzinga's stamp, not our observation),
pit_from 2009-04-27, as_known_from 20090427, modes replay only (the raw news corpus ends 2026-08-20; live would serve
stale values as current). Aliases asof:NEWSSENTIMENT:benzinga_tone -> tone_tx, benzinga_count -> n_articles.
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
N = 'benzinga_news_sentiment_daily'; e = by[N]
e['stamping']['stamp_trusted'] = True
e['pit_from'] = '2009-04-27'; e['as_known_from'] = '20090427'; e['modes'] = ['replay']
e['provenance']['producer'] = e['provenance']['producer'] + '. History is stamp_trusted: available_at = 23:59 ET of date_et and every contributing article has published_at <= it, but published_at is Benzinga\'s stamp, so vendor backfills and title/teaser edits are invisible (quantum-data p18c). Replay only until the raw news corpus resumes.'
for k, c in {'benzinga_tone': 'tone_tx', 'benzinga_count': 'n_articles'}.items():
    assert c in e['schema']; al['asof:NEWSSENTIMENT:' + k] = {'dataset': N, 'col': c, 'event_col': None, 'ticker_col': 'ticker'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
