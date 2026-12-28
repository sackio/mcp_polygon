# Weekly external-dataset sweep (Ben #massive 2026-11-04): search Kaggle, Hugging Face and Zenodo for each
# keyword in ../dataset_sweep_keywords.json, keep hits updated in the last DAYS days that were never shortlisted before,
# write .cache/dataset_sweep/<date>.json for the massive seat to triage. Zero LLM. Kaggle uses the pricetracker seat's
# account (read-only search). data.gov's CKAN API returns 404 (catalog moved, 2026-11-04), so it is not searched.
# A hit must contain at least min(2, n) of the keyword's words (len>=3) in its title, else it is noise. Usage: dataset_sweep.py [DAYS=8]
import sys, os, json, time, base64, datetime as dt, urllib.error, urllib.request, urllib.parse
H = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = H + '.cache/dataset_sweep/'; SEEN = OUT + 'seen.json'
DAYS = int(sys.argv[1]) if sys.argv[1:] else 8
sec = dict(l.strip().split('=', 1) for l in open('/mnt/nas/data/.secrets/outreach-accounts.env') if l.startswith('KAGGLE_PRICETRACKER_'))
KA = 'Basic ' + base64.b64encode((sec['KAGGLE_PRICETRACKER_USERNAME'].strip('"\'') + ':' + sec['KAGGLE_PRICETRACKER_API_KEY'].strip('"\'')).encode()).decode()
def get(u, auth=None):
    rq = urllib.request.Request(u, headers={'User-Agent': 'dataset-sweep/1', **({'Authorization': auth} if auth else {})})
    for wait in (20, 60, None):   # Zenodo answers 504 or nothing for minutes at a time (4 of 30 keywords lost 12-28)
        try:
            return json.load(urllib.request.urlopen(rq, timeout=60))
        except (urllib.error.HTTPError, OSError) as e:
            if wait is None or getattr(e, 'code', 500) < 500:
                raise
            time.sleep(wait)
q = urllib.parse.quote
def kaggle(k):
    for x in get(f'https://www.kaggle.com/api/v1/datasets/list?search={q(k)}&sortBy=updated&page=1', KA):
        yield x.get('ref'), x.get('title'), x.get('lastUpdated'), 'https://www.kaggle.com/datasets/' + x.get('ref', ''), x.get('totalBytes')
def hf(k):
    for x in get(f'https://huggingface.co/api/datasets?search={q(max(k.split(), key=len))}&sort=lastModified&direction=-1&limit=20'):
        yield x['id'], x['id'], x.get('lastModified'), 'https://huggingface.co/datasets/' + x['id'], None
def zenodo(k):
    for x in get(f'https://zenodo.org/api/records?q={q(" AND ".join(k.split()))}&sort=mostrecent&type=dataset&size=20')['hits']['hits']:
        yield str(x['id']), x['metadata'].get('title'), x.get('updated'), x['links'].get('self_html'), None
def main():
    os.makedirs(OUT, exist_ok=True)
    kw = json.load(open(H + 'data/registry/dataset_sweep_keywords.json'))
    seen = set(json.load(open(SEEN))) if os.path.exists(SEEN) else set()
    cut = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=DAYS)
    hits, errs = [], []
    for who in ('tradedesk', 'mind'):
        for k in kw[who]:
            for src, f in (('kaggle', kaggle), ('hf', hf), ('zenodo', zenodo)):
                try:
                    for ref, title, upd, url, size in f(k):
                        try: t = dt.datetime.fromisoformat(str(upd).replace('Z', '+00:00'))
                        except ValueError: continue
                        if t.tzinfo is None: t = t.replace(tzinfo=dt.timezone.utc)
                        key = src + ':' + str(ref)
                        w = [x.lower() for x in k.split() if len(x) >= 3]
                        if sum(x in str(title).lower().replace('-', ' ').replace('_', ' ') for x in w) < min(2, len(w)): continue
                        if t < cut or key in seen: continue
                        seen.add(key); hits.append(dict(src=src, keyword=k, asked_by=who, title=title, updated=str(upd), url=url, bytes=size))
                except Exception as e:
                    errs.append(f'{src} {k!r}: {str(e)[:80]}')
    p = OUT + dt.date.today().isoformat() + '.json'
    json.dump(dict(days=DAYS, hits=hits, errors=errs), open(p, 'w'), indent=1)
    json.dump(sorted(seen), open(SEEN, 'w'))
    print('SWEEP', 'hits', len(hits), 'errors', len(errs), p)
if __name__ == '__main__':
    main()
