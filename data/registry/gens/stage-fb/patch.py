#!/usr/bin/env python3
"""stage-fb: news_finbert_v1, FinBERT scores per (Benzinga article, ticker) as an as-of store (mind ASSIGN 12-11 22:30Z; Ben
#quantum-navigator 22:08Z: FinBERT "a model and a store all its own"; replaces retired benzinga_news_sentiment_daily). plan:P20
  source  mind export /mnt/nas/data/code/mind/data/exports/news_finbert/date=D.parquet (UTC day of event_time; final at .done)
  key (article_id, ticker)  entity_col ticker  event_time = published_at  immutable (a row is never rescored)
  available_at (mind's column): benzinga_news_headlines_firstseen_v1 landed_at when present, else published_at + 360 s (p99 landed
  lag on that store, n=3,986); live rows (scored < 24 h after publish) max(that, scored_at). model ProsusAI/finbert@0bc2ac10.
  pit_from 2026-12-07 (quantum-reviewer REFUSED 9bbf9b2 at 2009: before firstseen the +360 s fallback scores later-edited text; extend
  back once mind exports Benzinga last_updated and available_at = max(published+360s, last_updated)). 2026-12-10 final at staging."""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert 'news_finbert_v1' not in old
SRC = '/mnt/nas/data/code/mind/data/exports/news_finbert'
SCHEMA = {'article_id': 'string', 'ticker': 'string', 'event_time': 'timestamp_ns_utc', 'available_at': 'timestamp_ns_utc', 'avail_basis': 'string', 'text_basis': 'string',
          'p_pos': 'float32', 'p_neg': 'float32', 'p_neu': 'float32', 'score': 'float32', 'model_rev': 'string', 'scored_at': 'timestamp_ns_utc'}
import pyarrow.parquet as pq, glob
assert pq.read_schema(sorted(glob.glob(f'{SRC}/date=*.parquet'))[0]).names == list(SCHEMA)
e = copy.deepcopy(next(d for d in ds if d['name'] == 'mind_event'))
for k in ('explode', 'retired', 'duplicate_of', 'market_wide', 'market_wide_reason'):
    e.pop(k, None)
e.update(name='news_finbert_v1', owner='mind', publisher='massive', key=['article_id', 'ticker'], event_time_col='event_time', schema=SCHEMA,
         entity_col='ticker', value_kind={}, stamping={'asof_cadence': 'minute', 'avail_col': 'available_at'},
         frontier={'kind': 'schedule', 'schedule': 'mind server3 cron every 15 min (live); UTC day D final 2 h after it ends, at date=D.parquet.done'},
         revisions={'class': 'immutable'}, pit_from='2026-11-15', mode='event', modes=['live', 'replay'],
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/news_finbert_v1'},
         provenance={'kind': 'model', 'producer': f'mind FinBERT scorer (ProsusAI/finbert@0bc2ac10, mind@3d86ad60) over the title+teaser of benzinga_news_headlines_v2/_v2_intraday as first captured -> {SRC}/date=*.parquet; available_at = capture_at of the first snapshot holding the article (avail_basis first_capture_at; quantum-reviewer 22:34Z: those stores are first-capture for title/teaser, 0 diffs over 3,706,147 articles); text_basis names the store. cutoff = the revision 0bc2ac10 commit date on Hugging Face (measured)', 'cutoff': '2026-10-12T09:04:17Z'},
         source={'endpoint': None, 'lane': None, 'class': 'third_party'},
         planted_future={'key': {'article_id': '__planted__', 'ticker': '__planted__'}})
ds.append(e); ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

# v3 (12-12 00:03Z): mind@3d86ad60 rewrite under quantum-navigator 22:34Z rule; text_basis column; pit_from 2026-11-15.
