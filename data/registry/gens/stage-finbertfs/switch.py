#!/usr/bin/env python3
"""external.json and catalog.json rows of news_finbert_v1 -> the first-seen export. Same step as the publish. Default dry run; `go` writes. Hold /tmp/wdcat.lock. plan:P20"""
import json, os, sys
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); GO = sys.argv[1:] == ['go']; todo = []
NEW = {'path': '/mnt/nas/data/code/mind/data/exports/news_finbert_firstseen/date=*.parquet',
       'columns': 'article_id, ticker, event_time (published), available_at (scored_at live, first seen backfilled), avail_basis, text_basis, p_pos, p_neg, p_neu, score, model_rev, scored_at, title, teaser (the text scored)'}
for f, asc in (('external.json', False), ('catalog.json', True)):
    p = f'{R}/{f}'; raw = open(p).read(); d = json.loads(raw); assert json.dumps(d, indent=1, ensure_ascii=asc).strip() == raw.strip(), f
    (e,) = [x for x in (d['datasets'] if f == 'catalog.json' else d) if x['name'] == 'news_finbert_v1']; assert e['path'].endswith('/news_finbert/date=*.parquet'), e['path']
    e['path'] = NEW['path']; e['refresh'] = 'every 15 min (mind server3)'
    if isinstance(e.get('columns'), str) or f == 'external.json': e['columns'] = NEW['columns']
    todo.append((p, json.dumps(d, indent=1, ensure_ascii=asc))); print(f, 'columns now', str(e.get('columns'))[:160])
for p, s in todo:
    if GO: open(p + '.tt', 'w').write(s); os.replace(p + '.tt', p)
    print('wrote' if GO else 'would write', p)
