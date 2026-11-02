"""Wikidata ticker->enwiki article map + daily enwiki pageviews (user agent, all access) for US-listed tickers.

usage: wiki_ticker_pageviews.py map | views [--since YYYY-MM-DD] | all
  map   -> refdata/wikidata_ticker_article_map.parquet (ticker, exchange, qid, article, start, end; current Wikidata
           vintage: a ticker listed today may carry historical start/end qualifiers, many do not)
  views -> refdata/wikipedia_pageviews_daily.parquet (article, date, views, available_at). Incremental: re-fetches
           each article from its max(date)+1. available_at = date + 1d 01:00Z (Wikimedia publishes daily files
           shortly after midnight UTC and does not revise).
Sources: query.wikidata.org SPARQL and wikimedia.org REST pageviews (the apis gateway slugs wikidata-query and
wikipedia-pageviews wrap the same endpoints but cap results per call, so the backfill hits them directly).
"""
import sys, os, time, urllib.parse, concurrent.futures as cf
import requests, pandas as pd

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
MAP = R + 'wikidata_ticker_article_map.parquet'
PV = R + 'wikipedia_pageviews_daily.parquet'
UA = {'User-Agent': 'personal-research-dataset/1.0 (ben@sack.io)'}
US = {'New York Stock Exchange', 'Nasdaq', 'NASDAQ', 'NYSE American', 'NYSE Arca', 'American Stock Exchange',
      'Cboe BZX Exchange', 'BATS Global Markets', 'NYSE MKT', 'Nasdaq Global Select Market', 'Nasdaq Capital Market'}
Q = """SELECT ?item ?ticker ?exLabel ?article ?start ?end WHERE {
 ?item p:P414 ?st. ?st ps:P414 ?ex. ?st pq:P249 ?ticker.
 OPTIONAL{?st pq:P580 ?start} OPTIONAL{?st pq:P582 ?end}
 OPTIONAL{?article schema:about ?item; schema:isPartOf <https://en.wikipedia.org/>}
 SERVICE wikibase:label{bd:serviceParam wikibase:language "en".} }"""


def build_map():
    r = requests.get('https://query.wikidata.org/sparql', params={'query': Q, 'format': 'json'}, headers=UA, timeout=300)
    r.raise_for_status()
    rows = [{k: v['value'] for k, v in b.items()} for b in r.json()['results']['bindings']]
    d = pd.DataFrame(rows).rename(columns={'exLabel': 'exchange'})
    d['qid'] = d.item.str.rsplit('/', n=1).str[-1]
    d['article'] = d.article.map(lambda u: urllib.parse.unquote(u.rsplit('/', 1)[-1]).replace('_', ' ') if isinstance(u, str) else None)
    for c in ['start', 'end']:
        d[c] = pd.to_datetime(d.get(c), errors='coerce', utc=True).dt.date if c in d else None
    d['us_listed'] = d.exchange.isin(US)
    d = d[['ticker', 'exchange', 'us_listed', 'qid', 'article', 'start', 'end']].drop_duplicates()
    d['captured_at'] = pd.Timestamp.now(tz='UTC')
    d.to_parquet(MAP + '.part', index=False); os.replace(MAP + '.part', MAP)
    print('map', len(d), 'us', int(d.us_listed.sum()), 'with article', int(d[d.us_listed].article.notna().sum()), flush=True)


def fetch(a, start, end):
    t = urllib.parse.quote(a.replace(' ', '_'), safe='')
    u = (f'https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/{t}/daily/'
         f'{start:%Y%m%d}00/{end:%Y%m%d}00')
    for i in range(5):
        r = requests.get(u, headers=UA, timeout=60)
        if r.status_code == 200:
            return [(a, it['timestamp'][:8], it['views']) for it in r.json().get('items', [])]
        if r.status_code == 404:
            return []
        time.sleep(2 * (i + 1))
    raise RuntimeError(f'{a} {r.status_code}')


def build_views():
    m = pd.read_parquet(MAP)
    arts = sorted(set(m[m.us_listed & m.article.notna()].article))
    end = pd.Timestamp.utcnow().normalize().tz_localize(None) - pd.Timedelta(days=1)
    old = pd.read_parquet(PV) if os.path.exists(PV) else pd.DataFrame(columns=['article', 'date', 'views'])
    last = old.groupby('article').date.max().to_dict() if len(old) else {}
    jobs = []
    for a in arts:
        s = pd.Timestamp(last[a]) + pd.Timedelta(days=1) if a in last else pd.Timestamp('2015-07-01')
        if s <= end:
            jobs.append((a, s))
    out, err = [], 0
    with cf.ThreadPoolExecutor(8) as ex:
        for f in cf.as_completed([ex.submit(fetch, a, s, end) for a, s in jobs]):
            try:
                out += f.result()
            except Exception as e:
                err += 1
    n = pd.DataFrame(out, columns=['article', 'date', 'views'])
    n['date'] = pd.to_datetime(n.date, format='%Y%m%d')
    n['available_at'] = (n.date + pd.Timedelta(hours=25)).dt.tz_localize('UTC')
    d = pd.concat([old, n], ignore_index=True).drop_duplicates(['article', 'date'], keep='last').sort_values(['article', 'date'])
    d.to_parquet(PV + '.part', index=False); os.replace(PV + '.part', PV)
    print('views', len(arts), 'articles', len(jobs), 'new rows', len(n), 'errors', err, 'total', len(d),
          d.date.max(), flush=True)


if __name__ == '__main__':
    a = sys.argv[1:] or ['all']
    if a[0] in ('map', 'all'):
        build_map()
    if a[0] in ('views', 'all'):
        build_views()
