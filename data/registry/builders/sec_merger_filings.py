#!/usr/bin/env python3
"""sec_merger_filings_v1 (thread-tradedesk-108, ma merger-arb): every EDGAR filing of the merger/tender/delisting forms below, 2016-01+.
Source: EDGAR full-index form.idx per quarter (cached in .cache/edgar_full_index/) -> one row per accession, then the filing's
.hdr.sgml for ACCEPTANCE-DATETIME (America/New_York, to the second), FILED-AS-OF-DATE, SUBJECT COMPANY and FILED BY.
available_at = when a live reader can have the filing (_apis_util.edgar_release: acceptance + 5 min; 06:10 ET on the filing date if EDGAR held it overnight; navigator a3d5a408 2026-12-23). Header answers cached in refdata/_cache_sec_merger_hdr.jsonl (resumable).
-> refdata/sec_merger_filings_v1.parquet.  usage: sec_merger_filings.py [--since=2016] [--workers=4] [--out=sec_merger_filings_v2.parquet]
"""
import os, re, sys, json, time, threading, requests, datetime as dt, pandas as pd
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes
from _apis_util import edgar_release, check_release
from _edgar_calendar import open_on_or_after

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'; IX = ROOT + '.cache/edgar_full_index/'
OUT = R + 'sec_merger_filings_v1.parquet'; HC = R + '_cache_sec_merger_hdr.jsonl'
FORMS = {'SC 14D9', 'SC 14D9/A', 'SC TO-T', 'SC TO-T/A', 'DEFM14A', 'PREM14A', 'DEFM14C', '25-NSE'}
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
LOCK = threading.Lock(); LAST = [0.0]; GAP = 0.25  # ~4 req/s: the fleet shares one public IP for SEC (429s at 8/s on 10-28)


def get(url):
    for a in range(6):
        with LOCK:
            w = LAST[0] + GAP - time.time()
            if w > 0: time.sleep(w)
            LAST[0] = time.time()
        try:
            r = S.get(url, timeout=60)
            if r.status_code == 429: time.sleep(120); continue  # SEC blocks the IP ~10 min once over 10/s
            if r.status_code >= 500: time.sleep(5 * (a + 1)); continue
            return r
        except requests.RequestException: time.sleep(5 * (a + 1))
    return None


def quarter_index(y, q, current):
    f = f'{IX}form_{y}Q{q}.idx'
    # a closed quarter is final only when its file was fetched 7+ days after the quarter's end: the last run inside the quarter misses its last day
    final = pd.Timestamp(y + q // 4, q % 4 * 3 + 1, 8, tz='America/New_York')
    if not current and os.path.exists(f) and pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC') >= final: return open(f, encoding='latin-1').read()
    r = get(f'https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx')
    if r is None or not r.ok: raise RuntimeError(f'index {y}Q{q} http {getattr(r, "status_code", None)}')
    os.makedirs(IX, exist_ok=True); open(f + '.part', 'w', encoding='latin-1', errors='replace').write(r.text); os.replace(f + '.part', f)
    return r.text


ROW = re.compile(r'^(.+?)\s{2,}(.+?)\s{2,}(\d+)\s+(\d{4}-\d{2}-\d{2})\s+(edgar/\S+)\s*$')


def listings(since):
    now = pd.Timestamp.now(tz='America/New_York'); cq = (now.year, (now.month - 1) // 3 + 1); rows = []
    for y in range(since, now.year + 1):
        for q in range(1, 5):
            if (y, q) > cq or open_on_or_after(dt.date(y, q * 3 - 2, 1)) >= now.date(): break  # SEC posts a quarter's index the night after its first open day
            for ln in quarter_index(y, q, (y, q) == cq).splitlines():
                m = ROW.match(ln)
                if m and m.group(1).strip() in FORMS:
                    rows.append((m.group(1).strip(), m.group(2).strip(), m.group(3), m.group(4), m.group(5)))
    d = pd.DataFrame(rows, columns=['form', 'index_company', 'index_cik', 'filed_date', 'file'])
    d['accession'] = d.file.str.extract(r'(\d{10}-\d{2}-\d{6})')[0]
    return d


def tag(blk, t):
    m = re.search(r'<' + t + r'>([^\n<]*)', blk); return m.group(1).strip() if m else None


def header(k):
    acc, cik = k
    r = get(f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace("-", "")}/{acc}.hdr.sgml')
    if r is None: return None
    if not r.ok: return {'k': list(k), 'http': r.status_code}
    t = r.text; out = {'k': list(k), 'http': 200, 'accept': tag(t, 'ACCEPTANCE-DATETIME'), 'filed_as_of': tag(t, 'FILING-DATE') or tag(t, 'FILED-AS-OF-DATE')}
    for role, key in (('SUBJECT-COMPANY', 'subject'), ('FILED-BY', 'filer'), ('FILER', 'filer2')):
        i = t.find('<' + role + '>')
        if i >= 0:
            b = t[i:i + 3000]; out[key + '_cik'] = tag(b, 'CIK'); out[key + '_name'] = tag(b, 'CONFORMED-NAME')
    return out


def main():
    a = dict(x.lstrip('-').split('=', 1) for x in sys.argv[1:] if '=' in x)
    L = listings(int(a.get('since', 2016)))
    global OUT
    if 'out' in a: OUT = R + a['out']  # sec_merger_filings_v2 = --since=2004 --out=sec_merger_filings_v2.parquet (v1 stays 2016+)
    keys = sorted({(r.accession, r.index_cik) for r in L.drop_duplicates('accession').itertuples()})
    done = set()
    if os.path.exists(HC):
        for ln in open(HC): j = json.loads(ln); done.add(j['k'][0]) if j.get('http') == 200 else None
    todo = [k for k in keys if k[0] not in done]; print('accessions', len(keys), 'todo', len(todo), flush=True)
    fails = 0
    with open(HC, 'a') as f, ThreadPoolExecutor(int(a.get('workers', 4))) as ex:
        for i, j in enumerate(ex.map(header, todo)):
            if j is None or j.get('http') != 200: fails += 1
            if j is not None: f.write(json.dumps(j) + '\n')
            if i % 2000 == 0: f.flush(); print(i, flush=True)
    H = {}
    for ln in open(HC):
        j = json.loads(ln)
        if j.get('http') == 200 or j['k'][0] not in H: H[j['k'][0]] = j
    d = L.drop_duplicates('accession')[['form', 'accession', 'filed_date', 'index_company', 'index_cik']].copy()
    h = pd.DataFrame([{'accession': k, **{c: v.get(c) for c in ('accept', 'filed_as_of', 'subject_cik', 'subject_name', 'filer_cik',
                                                                  'filer_name', 'filer2_cik', 'filer2_name', 'http')}} for k, v in H.items()])
    d = d.merge(h, on='accession', how='left')
    # 25-NSE / DEFM14A etc. carry FILER only (filer == subject); SC 14D9 / SC TO-T carry SUBJECT COMPANY + FILED BY
    d['subject_cik'] = d.subject_cik.fillna(d.filer2_cik); d['subject_name'] = d.subject_name.fillna(d.filer2_name)
    d['filer_cik'] = d.filer_cik.fillna(d.filer2_cik); d['filer_name'] = d.filer_name.fillna(d.filer2_name)
    d['acceptance'] = pd.to_datetime(d.accept, format='%Y%m%d%H%M%S', errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT')
    d['filed_date'] = pd.to_datetime(d.filed_date)
    d['available_at'] = edgar_release(d.acceptance, d.filed_date).dt.tz_convert('America/New_York').fillna(d.filed_date.dt.tz_localize('America/New_York') + pd.Timedelta(hours=23, minutes=59))
    d['acceptance_missing'] = d.acceptance.isna()
    for c in ('subject_cik', 'filer_cik'): d[c] = pd.to_numeric(d[c], errors='coerce').astype('Int64')
    d = d[['form', 'accession', 'filer_cik', 'filer_name', 'subject_cik', 'subject_name', 'acceptance', 'filed_date', 'available_at',
           'acceptance_missing']].rename(columns={'subject_name': 'company_name'}).sort_values('available_at')
    check_release(d, 'available_at', 'acceptance', OUT)
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('rows', len(d), d.form.value_counts().to_dict(), 'acceptance_missing', int(d.acceptance_missing.sum()), 'fails', fails,
          'span', d.filed_date.min().date(), d.filed_date.max().date(), flush=True)


main()
