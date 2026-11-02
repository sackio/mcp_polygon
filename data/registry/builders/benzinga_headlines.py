#!/usr/bin/env python3
"""benzinga_news_headlines_v2: one row per Benzinga article, headline-level (no body) -> data/refdata/benzinga_news_headlines_v2.parquet
(v1 is frozen 2026-10-28: list(str) char-split tickers/channels/tags on flatfile rows whose raw value was a comma-joined string)
Cols: article_id, published_at (UTC), title, teaser, tickers, channels, tags, src ('flatfile' 2009..2026-08-20 from /mnt/store/zpolygon/benzinga_news_v1, 'rest' after via /benzinga/v2/news).
No first-seen/ingest time exists in either source: available_at = published_at is INFERRED (Benzinga publish stamp).
Usage: benzinga_headlines.py          full build (server5: reads the server5-local raw lane)
       benzinga_headlines.py --topup  re-pull REST from max(published_at)-2d and append unseen article_ids (~4 min, ~8.5 GB: off-hours only)
       benzinga_headlines.py --intraday  REST articles newer than the main file -> benzinga_news_headlines_v1_intraday.parquet (seconds; 09:10 ET sessions)"""
import os, sys, glob, time, requests, pandas as pd, pyarrow.parquet as pq
R = '/mnt/nas/data/code/forks/mcp_polygon/'; OUT = R + 'data/refdata/benzinga_news_headlines_v2.parquet'
RAW = '/mnt/store/zpolygon/benzinga_news_v1'
C = ['article_id', 'published_at', 'title', 'teaser', 'tickers', 'channels', 'tags']
K = [l.split('=', 1)[1].strip() for l in open(R + '.env') if l.startswith(('MASSIVE_API_KEY=', 'POLYGON_API_KEY='))][0]

def lst(x):
    # raw lane stores tickers/channels/tags as comma-joined strings; REST and some raw days as lists
    if isinstance(x, str): return [v.strip() for v in x.split(',') if v.strip()]
    return [str(v) for v in x] if x is not None and len(x) else []

def flat():
    fs = [f for f in sorted(glob.glob(RAW + '/*/*/*.parquet')) if '/2' in f[len(RAW):]]
    out = []
    for f in fs:
        if pq.ParquetFile(f).metadata.num_rows == 0: continue
        d = pq.read_table(f, columns=C).to_pandas()
        out.append(d)
    d = pd.concat(out, ignore_index=True)
    # raw lane: published_at is epoch-ms int, article_id carries a 'bz_' prefix (REST benzinga_id has none)
    d['published_at'] = pd.to_datetime(d.published_at.astype('int64'), unit='ms', utc=True); d['src'] = 'flatfile'
    d['article_id'] = d.article_id.astype(str).str.replace('^bz_', '', regex=True)
    return d

def rest(since):
    s = requests.Session(); s.headers['Authorization'] = 'Bearer ' + K
    url, p, rows = 'https://api.massive.com/benzinga/v2/news', {'published.gte': since, 'limit': 5000, 'sort': 'published.asc'}, []
    while url:
        for a in range(6):
            r = s.get(url, params=p, timeout=180)
            if r.status_code != 429: break
            time.sleep(3 + 3 * a)
        r.raise_for_status(); j = r.json()
        for a in j.get('results', []):
            rows.append((str(a['benzinga_id']), a['published'], a.get('title'), a.get('teaser'), lst(a.get('tickers')), lst(a.get('channels')), lst(a.get('tags'))))
        url, p = j.get('next_url'), None
    d = pd.DataFrame(rows, columns=C); d['published_at'] = pd.to_datetime(d.published_at, utc=True); d['src'] = 'rest'
    return d

if __name__ == '__main__':
    if '--intraday' in sys.argv:  # light: never loads the main file's text columns
        old = pq.read_table(OUT, columns=['article_id', 'published_at']).to_pandas()
        new = rest((old.published_at.max() - pd.Timedelta(days=2)).strftime('%Y-%m-%d'))
        new = new[~new.article_id.isin(set(old.article_id))].drop_duplicates('article_id').sort_values('published_at').reset_index(drop=True)
        o = OUT.replace('.parquet', '_intraday.parquet'); new.to_parquet(o + '.part', index=False); os.replace(o + '.part', o)
        print(len(new), 'intraday rows', new.published_at.max(), flush=True); sys.exit()
    if '--topup' in sys.argv:
        old = pd.read_parquet(OUT); since = (old.published_at.max() - pd.Timedelta(days=2)).strftime('%Y-%m-%d')
        new = rest(since); new = new[~new.article_id.isin(set(old.article_id))]
        d = pd.concat([old, new], ignore_index=True)
    else:
        f = flat(); since = (f.published_at.max() - pd.Timedelta(days=2)).strftime('%Y-%m-%d')
        r = rest(since); d = pd.concat([f, r[~r.article_id.isin(set(f.article_id))]], ignore_index=True)
    d['article_id'] = d.article_id.astype(str)
    for c in ('tickers', 'channels', 'tags'): d[c] = d[c].map(lst)
    d = d.drop_duplicates('article_id', keep='first').sort_values('published_at', kind='stable').reset_index(drop=True)
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print(len(d), 'rows', d.published_at.min(), d.published_at.max(), d.src.value_counts().to_dict(), flush=True)
