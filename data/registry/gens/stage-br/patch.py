#!/usr/bin/env python3
"""Signed gen (12-07): benzinga_news_sentiment_daily breaks [n_articles at 2026-08-20] (navigator ec74ef22: raw corpus -> mind live lane,
measured 07-29..08-19) + frontier.dense true on benzinga_news_sentiment_daily, mcap_daily_pit_v1, iborrowdesk_daily_v1 (quantum-data ec7ffd1b;
store_door refuses a dense store whose frontier is ahead of its newest row). Schema quantum-feed@d08d93820 (qd/ratios-pit).
Usage: QF_PIPELINE=<pipeline> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
N = 'benzinga_news_sentiment_daily'
by[N]['breaks'] = [{'col': 'n_articles', 'at': '2026-08-20', 'ratio': {'weekday': 0.907, 'weekend': 0.264},
    'basis': 'mind live lane (news_articles benzinga, vendor polygon) vs raw corpus articles over the overlap 2026-07-29..08-19: 16 weekdays 20,108/22,160, 6 weekend days 142/538; ticker-rows 0.857/0.365',
    'note': 'source switches at 2026-08-20 (mcp_polygon@61067cc); no rescaling; tone_t/tone_tx carry no break'}]
by[N]['provenance']['producer'] = by[N]['provenance']['producer'].replace('over /mnt/store/zpolygon/benzinga_news_v1 (ends 2026-08-20)', 'over /mnt/store/zpolygon/benzinga_news_v1 to 2026-08-19 ET, then mind news_articles (benzinga, vendor polygon) via mind\'s daily extract (mcp_polygon@61067cc)')
for n in (N, 'mcap_daily_pit_v1', 'iborrowdesk_daily_v1'): by[n]['frontier'] = dict(by[n]['frontier'], dense=True)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
