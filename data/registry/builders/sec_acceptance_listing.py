#!/usr/bin/env python3
"""sec_acceptance_listing: EDGAR ACCEPTANCE-DATETIME for exchange listing/delisting filings -> refdata/sec_acceptance_listing_v1.parquet.
Input: every accessionNumber in refdata/exchange_listing_notices_v2.parquet with form in FORMS (25, 25-NSE, 25-NSE/A, 8-A12B, 8-A12B/A).
Output cols: accession, form, cik, filedDate, acceptance_et (EDGAR wall clock, naive ET), acceptance_utc, source_url, captured_at.
acceptance_utc = the <ACCEPTANCE-DATETIME> line of <filing dir>/<accession>.hdr.sgml, localized America/New_York -> UTC (EXACT, EDGAR's own stamp).
Rows where the header has no acceptance line or the fetch fails are not written; they are retried on the next run.
Asked by quantum-data for ticker_events_pit_v1 (basis sec_accepted replaces the filedDate 23:59 ET bound; ATC d1a9d94d, plan:P20).
Incremental: fetches only accessions not already in the output, newest filedDate first, at most --max per run (default 20000) and at most 6600 s per run (exits 0 with progress saved), ~8 req/s (SEC fair-access is 10/s).
k8s CronJob massive-sec-acceptance-listing (jobs.tsv) after the exchange_listing_notices refresh."""
import os, re, sys, time
import pandas as pd, requests
R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SRC, OUT = R + 'exchange_listing_notices_v2.parquet', R + 'sec_acceptance_listing_v1.parquet'
FORMS = ['25', '25-NSE', '25-NSE/A', '8-A12B', '8-A12B/A']
MAX = int(sys.argv[sys.argv.index('--max') + 1]) if '--max' in sys.argv else 20000
S = requests.Session(); S.headers['User-Agent'] = 'Ben Sack research ben@sack.io'
d = pd.read_parquet(SRC, columns=['form', 'filedDate', 'cik', 'accessionNumber', 'filingIndexUrl'])
d = d[d.form.isin(FORMS) & d.accessionNumber.notna()].drop_duplicates('accessionNumber')
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
todo = d[~d.accessionNumber.isin(old.accession)] if old is not None else d
todo = todo.sort_values('filedDate', ascending=False).head(MAX)
print('input', len(d), 'have', 0 if old is None else len(old), 'todo', len(todo), flush=True)

def hdr_url(r):
    u = r.filingIndexUrl if isinstance(r.filingIndexUrl, str) and r.filingIndexUrl.startswith('http') else None
    base = u.rsplit('/', 1)[0] if u else f'https://www.sec.gov/Archives/edgar/data/{int(r.cik)}/{r.accessionNumber.replace("-", "")}'
    return f'{base}/{r.accessionNumber}.hdr.sgml'

def fetch(url):
    for k in range(4):
        try:
            x = S.get(url, timeout=30)
            if x.status_code == 200: return x.text
            if x.status_code == 404: return None
        except Exception: pass
        time.sleep(2 * (k + 1))
    return None

rows, miss, t0 = [], 0, time.time()
def save():
    global old, rows
    if not rows: return
    n = pd.DataFrame(rows)
    et = pd.to_datetime(n.acceptance_et, format='%Y%m%d%H%M%S')
    n['acceptance_utc'] = et.dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT').dt.tz_convert('UTC')
    n['acceptance_et'] = et
    n['captured_at'] = pd.Timestamp.now(tz='UTC').floor('s')
    old = n if old is None else pd.concat([old, n], ignore_index=True).drop_duplicates('accession', keep='first')
    tmp = OUT + '.tmp'; old.sort_values('acceptance_utc', kind='stable').reset_index(drop=True).to_parquet(tmp, index=False)
    os.chmod(tmp, 0o644); os.replace(tmp, OUT); rows = []

BUDGET = 6600  # stop cleanly before the CronJob's `timeout 7200`; rows are saved every 500 and the rest resume next run
for i, r in enumerate(todo.itertuples(index=False), 1):
    if time.time() - t0 > BUDGET: print('budget reached at', i - 1, 'of', len(todo), flush=True); break
    t = time.time(); u = hdr_url(r); txt = fetch(u)
    m = re.search(r'<ACCEPTANCE-DATETIME>(\d{14})', txt or '')
    if m: rows.append({'accession': r.accessionNumber, 'form': r.form, 'cik': None if pd.isna(r.cik) else int(r.cik),
                       'filedDate': r.filedDate, 'acceptance_et': m.group(1), 'source_url': u})
    else: miss += 1
    if i % 500 == 0: save(); print(i, 'done', 'miss', miss, f'{time.time() - t0:.0f}s', flush=True)
    time.sleep(max(0, 0.125 - (time.time() - t)))
save()
if miss == 0 and len(todo) < MAX and (old is None or todo.accessionNumber.isin(old.accession).all()): open(OUT + '.checked', 'a').close(); os.utime(OUT + '.checked')   # ran OK, maybe nothing new: build_catalog reads this as fresh (STALE 12-29 after a quiet holiday week)
o = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame()
print('rows', len(o), 'miss_this_run', miss, 'null_utc', int(o.acceptance_utc.isna().sum()) if len(o) else 0, flush=True)
