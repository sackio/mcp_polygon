#!/usr/bin/env python3
"""benzinga_headlines_firstseen: first-seen capture of Benzinga news headlines (navigator 51d659af 12-06, plan:P20).
benzinga_news_headlines_v2 has no first-seen stamp (published_at is the vendor's and can be backdated), so it cannot be replayed.
Every minute (every 5 min until 2026-12-26) this polls REST /benzinga/v2/news for articles published in the last 2 days and appends each article_id NOT seen
before, stamped captured_at = when this poll saw it and landed_at = when the row became readable (rename held until the clock
passes it, as benzinga_vintages.py). Gate replay on landed_at. An article first published, or backdated, more than 2 days before
its first poll is never captured (published.gte window).
Output: data/refdata/benzinga_news_headlines_firstseen_v1/<capture date UTC>.parquet (append-only per day; rows never rewritten).
  cols: article_id, published_at, last_updated, title, teaser, tickers, channels, tags, captured_at, landed_at, seed
  seed=True: rows already listed at the very first poll (captured_at = "existed by then", not a publication measurement).
Run by the massive-loop Deployment (jobs.tsv benzinga_headlines_firstseen). Last line starts 'firstseen'."""
import os, sys, time, glob, requests, pandas as pd

REPO = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..')
D = os.path.join(REPO, 'data', 'refdata', 'benzinga_news_headlines_firstseen_v1')
K = [l.split('=', 1)[1].strip() for l in open(os.path.join(REPO, '.env')) if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]
C = ['article_id', 'published_at', 'last_updated', 'title', 'teaser', 'tickers', 'channels', 'tags']


def lst(x):
    return [str(v) for v in x] if isinstance(x, list) else ([s.strip() for s in str(x).split(',') if s.strip()] if x else [])


def fetch(since):
    s = requests.Session(); s.headers['Authorization'] = 'Bearer ' + K
    url, p, rows = 'https://api.massive.com/benzinga/v2/news', {'published.gte': since, 'limit': 5000, 'sort': 'published.asc'}, []
    for _ in range(50):
        r = s.get(url, params=p, timeout=60); r.raise_for_status(); j = r.json()
        for a in j.get('results') or []:
            rows.append((str(a['benzinga_id']), a.get('published'), a.get('last_updated'), a.get('title'), a.get('teaser'),
                         lst(a.get('tickers')), lst(a.get('channels')), lst(a.get('tags'))))
        url, p = j.get('next_url'), None
        if not url: break
    d = pd.DataFrame(rows, columns=C)
    d['published_at'] = pd.to_datetime(d.published_at, utc=True)
    d['last_updated'] = pd.to_datetime(d.last_updated, utc=True, errors='coerce')
    return d.drop_duplicates('article_id')


os.makedirs(D, exist_ok=True)
now = pd.Timestamp.now(tz='UTC').floor('s')
files = sorted(glob.glob(os.path.join(D, '[0-9]' * 4 + '-*.parquet')))
seed = not files
seen = set()
for f in files[-4:]:   # the poll window is 2 days, so only the last few capture days can hold an id it returns
    seen |= set(pd.read_parquet(f, columns=['article_id']).article_id)
new = fetch((now - pd.Timedelta(days=2)).strftime('%Y-%m-%d'))
new = new[~new.article_id.isin(seen)].sort_values('published_at', kind='stable').reset_index(drop=True)
out = os.path.join(D, now.strftime('%Y-%m-%d') + '.parquet')
if len(new):
    new['captured_at'] = now; new['seed'] = seed
    old = pd.read_parquet(out) if os.path.exists(out) else None
    while True:
        land = pd.Timestamp.now(tz='UTC').ceil('s') + pd.Timedelta(seconds=20); new['landed_at'] = land
        z = new if old is None else pd.concat([old, new], ignore_index=True)
        z.to_parquet(out + '.part', index=False)
        if pd.Timestamp.now(tz='UTC') < land: break
    time.sleep(max(0.0, (land - pd.Timestamp.now(tz='UTC')).total_seconds()) + 0.5)
    os.replace(out + '.part', out); os.utime(out, None)
print('firstseen', now.strftime('%Y-%m-%dT%H:%M:%SZ'), 'new', len(new), 'seed' if seed else '', 'file', os.path.basename(out))
sys.stdout.flush(); sys.stderr.flush(); os._exit(0)
