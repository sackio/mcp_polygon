#!/usr/bin/env python3
"""stage-lm: news_lm_v1, Loughran-McDonald word counts per (Benzinga article, ticker) as an as-of store (mind ASK 12-15 00:29Z,
quantum-navigator ASSIGN 00:30Z / mind/p6o; replaces retired benzinga_news_sentiment_daily as the tone source). plan:P20
  source  mind export /mnt/nas/data/code/mind/data/exports/news_lm/date=D.parquet (UTC day of event_time; final at .done);
          mind@1266bcfc scripts/news-lm-counts.py; dictionary news_lm/_dictionary/lm_master_2011_v1.parquet (seeded from
          builders/lm_pos_neg_words.csv), dict_version per row
  key (article_id, ticker)  entity_col ticker  event_time = published  immutable (a row is never recounted)
  available_at (mind's column): first headlines_v2 capture (avail_basis first_capture_at) from 2026-11-15. Before 11-15 the text
  is the 11-14 snapshot and available_at = published_at ASSUMED (avail_basis published_at_assumed): NOT point-in-time, so
  pit_from 2026-11-15, the same rule as news_finbert_v1 (quantum-reviewer 22:34Z 12-11)."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'news_lm_v1' not in old
SRC = '/mnt/nas/data/code/mind/data/exports/news_lm'
SCHEMA = {'article_id': 'string', 'ticker': 'string', 'event_time': 'timestamp_ns_utc', 'published_ns': 'int64',
          'available_at': 'timestamp_ns_utc', 'avail_basis': 'string', 'text_basis': 'string',
          'lm_pos': 'int32', 'lm_neg': 'int32', 'lm_words': 'int32', 'dict_version': 'string'}
import pyarrow.parquet as pq
assert pq.read_schema(f'{SRC}/date=2026-12-13.parquet').names == list(SCHEMA)
e = copy.deepcopy(next(d for d in ds if d['name'] == 'news_finbert_v1'))
e.update(name='news_lm_v1', schema=SCHEMA,
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/news_lm_v1'},
         provenance={'kind': 'computed', 'producer': f'mind Loughran-McDonald counter (mind@1266bcfc scripts/news-lm-counts.py; dictionary '
                     f'{SRC}/_dictionary/lm_master_2011_v1.parquet, dict_version per row) over the title+teaser of '
                     f'benzinga_news_headlines_v2/_v2_intraday as first captured -> {SRC}/date=*.parquet; available_at = capture_at of '
                     'the first snapshot holding the article (avail_basis first_capture_at, >= 2026-11-15); rows before 11-15 carry '
                     'published_at_assumed and are before pit_from'},
         pit_from='2026-11-15')
e.pop('planted_future', None); e['planted_future'] = {'key': {'article_id': '__planted__', 'ticker': '__planted__'}}
ds.append(e); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
