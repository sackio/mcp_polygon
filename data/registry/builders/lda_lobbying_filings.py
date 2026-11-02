"""Lobbying Disclosure Act filings (LD-1 registrations, LD-2 quarterly reports, amendments) from lda.gov API v1.

usage: lda_lobbying_filings.py backfill [YEAR ...]   (default 1999..current; per-year parts, resumable)
       lda_lobbying_filings.py daily                 (filings posted in the last 3 days)
-> refdata/lda_lobbying_filings.parquet, one row per filing_uuid.
available_at = dt_posted (MEASURED, when lda.gov posted the filing). Amendments are separate filings with their own
dt_posted; never overwrite an original with its amendment when backtesting.
client ticker: exact normalised client name vs historical listed-company names (ticker_snapshots_monthend), same
matcher as usaspending_contract_txns; client_ticker is null where no listed issuer matches (most clients).
The apis lobbying-disclosures slug wraps the same keyless API with a 500-row cap, so the backfill calls lda.gov directly.
"""
import sys, os, time, requests, pandas as pd

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'
OUT = ROOT + 'data/refdata/lda_lobbying_filings.parquet'
PARTS = ROOT + '.cache/lda_parts/'
API = 'https://lda.gov/api/v1/filings/'


def get(params):
    for i in range(8):
        try:
            r = requests.get(API, params=params, timeout=120)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429:
                time.sleep(int(r.headers.get('Retry-After', 30)))
                continue
        except Exception:
            pass
        time.sleep(5 * (i + 1))
    raise RuntimeError(str(params))


def row(f):
    acts, reg, cli = f.get('lobbying_activities') or [], f.get('registrant') or {}, f.get('client') or {}
    return {'filing_uuid': f.get('filing_uuid'), 'filing_type': f.get('filing_type'),
            'filing_type_display': f.get('filing_type_display'), 'filing_year': f.get('filing_year'),
            'filing_period': f.get('filing_period'), 'dt_posted': f.get('dt_posted'),
            'registrant_id': reg.get('id'), 'registrant': reg.get('name'), 'client_id': cli.get('id'),
            'client': cli.get('name'), 'client_description': cli.get('general_description'),
            'income': f.get('income'), 'expenses': f.get('expenses'),
            'issue_codes': '; '.join(sorted({a.get('general_issue_code') or '' for a in acts})),
            'issue_text': ' | '.join((a.get('description') or '')[:300] for a in acts)[:2000],
            'gov_entities': '; '.join(sorted({e.get('name') or '' for a in acts for e in a.get('government_entities') or []})),
            'filing_document_url': f.get('filing_document_url')}


def pull(params):
    out, page = [], 1
    while True:
        j = get({**params, 'page': page, 'page_size': 25, 'ordering': 'dt_posted'})
        out += [row(f) for f in j.get('results', [])]
        if not j.get('next'):
            return out
        page += 1
        time.sleep(0.4)


def tidy(d):
    d['available_at'] = pd.to_datetime(d.dt_posted, utc=True, errors='coerce', format='ISO8601')  # ISO8601: inferred format NaT'd 643k rows with other fraction widths (10-31)
    for c in ['income', 'expenses']:
        d[c] = pd.to_numeric(d[c], errors='coerce')
    return d


def combine():
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from usaspending_contract_txns import names, norm
    fs = sorted(f for f in os.listdir(PARTS) if f.endswith('.parquet'))
    d = pd.concat([pd.read_parquet(PARTS + f) for f in fs], ignore_index=True)
    d['available_at'] = pd.to_datetime(d.dt_posted, utc=True, errors='coerce', format='ISO8601')  # re-derive: parts written before the 10-31 parse fix
    d = d.sort_values('available_at').drop_duplicates('filing_uuid', keep='last')
    m = names()
    d['client_norm'] = d.client.map(norm)
    mm = d[['filing_uuid', 'client_norm', 'available_at']].merge(m, left_on='client_norm', right_on='nn')
    t = mm.available_at.dt.tz_localize(None)
    mm['_w'] = ((t >= mm.first_snapshot - pd.Timedelta(days=31)) & (t <= mm.last_snapshot + pd.Timedelta(days=31))).astype(int)
    mm = mm.sort_values(['filing_uuid', '_w', 'last_snapshot']).drop_duplicates('filing_uuid', keep='last')
    d = d.merge(mm[['filing_uuid', 'ticker', 'cik', '_w']].rename(columns={'ticker': 'client_ticker', 'cik': 'client_cik'}),
                on='filing_uuid', how='left')
    d['client_ticker_window_ok'] = d.pop('_w').fillna(0).astype(bool)
    d = d.sort_values('available_at').reset_index(drop=True)
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('lda_lobbying_filings', len(d), 'with ticker', int(d.client_ticker.notna().sum()), d.available_at.min(),
          d.available_at.max(), flush=True)


if __name__ == '__main__':
    os.makedirs(PARTS, exist_ok=True)
    a = sys.argv[1:] or ['daily']
    if a[0] == 'backfill':
        cur = pd.Timestamp.now().year
        for y in [int(x) for x in a[1:]] or range(1999, cur + 1):
            p = PARTS + f'Y{y}.parquet'
            if os.path.exists(p) and y < cur:
                continue
            d = pd.DataFrame(pull({'filing_year': y}))
            if len(d):
                tidy(d).to_parquet(p, index=False)
            print('year', y, len(d), flush=True)
    else:
        since = (pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=3)).strftime('%Y-%m-%d')
        d = pd.DataFrame(pull({'filing_dt_posted_after': since}))
        if len(d):
            tidy(d).to_parquet(PARTS + f'daily_{pd.Timestamp.now():%Y%m%d}.parquet', index=False)
        print('daily', len(d), flush=True)
    combine()
