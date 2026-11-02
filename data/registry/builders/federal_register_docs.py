"""Federal Register documents 1994+ with public-inspection filing time, point-in-time.

usage: federal_register_docs.py [backfill | daily]     (daily = last 10 days, idempotent)
-> refdata/federal_register_docs.parquet, one row per document_number.
available_at = min(public inspection filed_at, publication_date 06:00 America/New_York).
Public inspection (filed_at, from /public-inspection-documents, MEASURED) exists from ~2012; before that, and for
documents never placed on PI, available_at falls back to publication 06:00 ET (available_at_basis says which).
Source: federalregister.gov API v1 directly (the apis federal-register slug wraps it with a per-call cap).
"""
import sys, os, time, requests, pandas as pd

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'federal_register_docs.parquet'
API = 'https://www.federalregister.gov/api/v1/'
F = ['document_number', 'type', 'agencies', 'publication_date', 'title', 'abstract', 'cfr_references', 'docket_ids',
     'significant', 'regulation_id_numbers', 'effective_on', 'comments_close_on', 'html_url']


def get(path, params):
    for i in range(6):
        try:
            r = requests.get(API + path, params=params, timeout=120)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
        time.sleep(3 * (i + 1))
    raise RuntimeError(f'{path} {params}')


def docs(a, b):
    out, page = [], 1
    while True:
        j = get('documents.json', {'per_page': 1000, 'page': page, 'order': 'oldest', 'fields[]': F,
                                   'conditions[publication_date][gte]': a, 'conditions[publication_date][lte]': b})
        out += j.get('results', [])
        if page >= (j.get('total_pages') or 1):
            return out
        page += 1


def pi(day):
    j = get('public-inspection-documents.json', {'conditions[available_on]': day, 'per_page': 1000})
    return [(x.get('document_number'), x.get('filed_at'), x.get('filing_type')) for x in j.get('results', [])]


def build(start, end):
    rows, pis = [], []
    for m in pd.date_range(start, end, freq='MS').union([pd.Timestamp(start)]):
        a = max(m, pd.Timestamp(start)); b = min(m + pd.offsets.MonthEnd(0), pd.Timestamp(end))
        if a > b:
            continue
        rows += docs(f'{a:%Y-%m-%d}', f'{b:%Y-%m-%d}')
        if b >= pd.Timestamp('2010-01-01'):
            for d in pd.bdate_range(a - pd.Timedelta(days=10), b):
                pis += pi(f'{d:%Y-%m-%d}')
        print('month', f'{a:%Y-%m}', len(rows), len(pis), flush=True)
    d = pd.DataFrame(rows)
    if d.empty:
        return d
    d['agencies'] = d.agencies.map(lambda L: '; '.join(x.get('name') or x.get('raw_name') or '' for x in (L or [])))
    d['agency_slugs'] = [None] * len(d)
    d['cfr_references'] = d.cfr_references.map(lambda L: '; '.join(f"{x.get('title')} CFR {x.get('part')}" for x in (L or [])))
    for c in ['docket_ids', 'regulation_id_numbers']:
        d[c] = d[c].map(lambda L: '; '.join(map(str, L or [])))
    p = pd.DataFrame(pis, columns=['document_number', 'pi_filed_at', 'pi_filing_type']).dropna(subset=['pi_filed_at'])
    p['pi_filed_at'] = pd.to_datetime(p.pi_filed_at, utc=True, errors='coerce')  # FR has typo'd years (0012-03-12)
    p = p.dropna(subset=['pi_filed_at'])
    p = p.sort_values('pi_filed_at').drop_duplicates('document_number')
    d = d.drop(columns=['agency_slugs']).merge(p, on='document_number', how='left')
    pub = (pd.to_datetime(d.publication_date) + pd.Timedelta(hours=6)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    d['available_at'] = pd.concat([pub, d.pi_filed_at], axis=1).min(axis=1)
    d['available_at_basis'] = (d.pi_filed_at.notna() & (d.pi_filed_at < pub)).map({True: 'public_inspection', False: 'publication_0600ET'})
    return d


def save(n):
    if os.path.exists(OUT):
        n = pd.concat([pd.read_parquet(OUT), n], ignore_index=True)
    n = n.drop_duplicates('document_number', keep='last').sort_values('available_at').reset_index(drop=True)
    n.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('federal_register_docs', len(n), n.publication_date.min(), n.publication_date.max(), flush=True)


if __name__ == '__main__':
    mode = (sys.argv[1:] or ['daily'])[0]
    today = pd.Timestamp.now(tz='America/New_York').normalize().tz_localize(None)
    if mode == 'backfill':
        for y in range(int((sys.argv[2:] or [1994])[0]), today.year + 1):
            save(build(f'{y}-01-01', min(pd.Timestamp(f'{y}-12-31'), today)))
    else:
        save(build(today - pd.Timedelta(days=10), today + pd.Timedelta(days=1)))
