#!/usr/bin/env python3
"""sec_13d_filings_2004_2012_v1 (thread-tradedesk-108, ma): SC 13D and SC 13D/A filings 2004Q1..2012Q4, the pre-XML history that
sec_13d_filings (2013+) lacks, in the same columns. Universe: EDGAR full-index form.idx per quarter (cached in .cache/edgar_full_index/).
Per filing: ONE request for the complete submission .txt, streamed and cut at 300 KB (header + cover pages; exhibits never downloaded).
Header: ACCEPTANCE-DATETIME (acceptedAt, America/New_York), FILED-AS-OF-DATE, SUBJECT COMPANY (target) and FILED BY (filer) blocks.
Cover page: CUSIP = the 9-char token just above "(CUSIP Number)" or after "CUSIP No."; percentOfClass = LARGEST "row 13" percent (PERCENT OF CLASS
REPRESENTED BY AMOUNT IN ROW (11)) across reporting persons, like sec_13d_filings (not a group sum). Text-parsed, so fill rates are lower
than the XML era. ticker from SEC's CURRENT company_tickers.json on targetCik (delisted targets have none).
Cache: refdata/_cache_sec_13d_2004_2012.jsonl, one line per accession (resumable). SEC: <=4 req/s for the fleet's IP, GAP=0.3, run
ALONE among SEC builders. Off-hours, nice 19.
-> refdata/sec_13d_filings_2004_2012_v1.parquet.  usage: sec_13d_2004_2012.py [--limit=N] [--workers=3] | build
"""
import os, re, sys, json, time, html, threading, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes
from _apis_util import edgar_release, check_release

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'; IX = ROOT + '.cache/edgar_full_index/'
OUT = R + 'sec_13d_filings_2004_2012_v1.parquet'; HC = R + '_cache_sec_13d_2004_2012.jsonl'
FORMS = {'SC 13D', 'SC 13D/A'}
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
LOCK = threading.Lock(); WL = threading.Lock(); LAST = [0.0]; GAP = 0.3
ROW = re.compile(r'^(.+?)\s{2,}(.+?)\s{2,}(\d+)\s+(\d{4}-\d{2}-\d{2})\s+(edgar/\S+)\s*$')
CUSIP_TOK = re.compile(r'(?<![0-9A-Za-z])([0-9][0-9A-Z]{5}[ \-]?[0-9A-Z]{2}[ \-]?[0-9])(?![0-9A-Za-z])')  # issuer part starts with a digit in practice
PCT = re.compile(r'PERCENT\s+OF\s+CLASS\s+REPRESENTED\s+BY\s+AMOUNT\s+IN\s+ROW\s*\(?\s*11\s*\)?(.{0,400}?)(\d{1,3}(?:\.\d+)?)\s*%', re.I | re.S)


def get_doc(url):
    for a in range(6):
        with LOCK:
            w = LAST[0] + GAP - time.time()
            if w > 0: time.sleep(w)
            LAST[0] = time.time()
        try:
            with S.get(url, timeout=90, stream=True) as r:
                if r.status_code == 429: time.sleep(120); continue  # SEC blocks the IP ~10 min once over 10/s
                if r.status_code >= 500: time.sleep(5 * (a + 1)); continue
                if not r.ok: return r.status_code, ''
                buf = []; n = 0
                for ch in r.iter_content(1 << 16, decode_unicode=False):
                    s = ch.decode('latin-1'); buf.append(s); n += len(s)
                    if n > 300_000: break
                return 200, ''.join(buf)
        except requests.RequestException: time.sleep(5 * (a + 1))
    return None, ''


def listings():
    rows = []
    for y in range(2004, 2013):
        for q in range(1, 5):
            f = f'{IX}form_{y}Q{q}.idx'
            if not os.path.exists(f):
                code, t = get_doc(f'https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx')
                if code != 200: raise RuntimeError(f'index {y}Q{q} http {code}')
                open(f + '.part', 'w', encoding='latin-1', errors='replace').write(t); os.replace(f + '.part', f)
            for ln in open(f, encoding='latin-1'):
                m = ROW.match(ln)
                if m and m.group(1).strip() in FORMS:
                    rows.append((m.group(1).strip(), m.group(4), m.group(5)))
    d = pd.DataFrame(rows, columns=['form', 'filedDate', 'file'])
    d['accession'] = d.file.str.extract(r'(\d{10}-\d{2}-\d{6})')[0]
    return d.drop_duplicates('accession')


def block(t, name):
    m = re.search(name + r':(.*?)(?=\n[A-Z][A-Z \-]+:\s*\n|</SEC-HEADER>|\Z)', t, re.S)
    if not m: return None, None
    b = m.group(1)
    nm = re.search(r'COMPANY CONFORMED NAME:\s*([^\n]+)', b); ck = re.search(r'CENTRAL INDEX KEY:\s*(\d+)', b)
    return (nm.group(1).strip() if nm else None), (ck.group(1).lstrip('0') if ck else None)


def parse(t):
    hdr = t.split('</SEC-HEADER>')[0]
    acc = re.search(r'ACCEPTANCE-DATETIME>\s*(\d{14})', hdr)
    tn, tc = block(hdr, 'SUBJECT COMPANY'); fn, fc = block(hdr, 'FILED BY')
    body = html.unescape(re.sub(r'<[^>]+>', ' ', t[len(hdr):]))
    body = re.sub(r'[ \t\xa0]+', ' ', body)
    cusip = None
    for cm in re.finditer(r'CUSIP', body[:60000], re.I):  # cover pages put the number just ABOVE "(CUSIP Number)", or after "CUSIP No."
        before = CUSIP_TOK.findall(body[max(0, cm.start() - 250):cm.start()]); after = CUSIP_TOK.findall(body[cm.end():cm.end() + 120])
        tok = after[0] if re.match(r'\s*(?:NO|NUMBER|#)', body[cm.end():cm.end() + 12], re.I) and after else (before[-1] if before else (after[0] if after else None))
        if tok: cusip = re.sub(r'[ \-]', '', tok); break
    pcts = [float(m.group(2)) for m in PCT.finditer(body) if float(m.group(2)) <= 100]
    return dict(acceptedAt=acc.group(1) if acc else None, targetName=tn, targetCik=tc, filerName=fn, filerCik=fc,
                cusip=cusip, percentOfClass=max(pcts) if pcts else None, n_pct=len(pcts))


def fetch(r):
    url = 'https://www.sec.gov/Archives/' + r['file']
    code, t = get_doc(url)
    out = dict(accession=r['accession'], form=r['form'], filedDate=r['filedDate'], url=url, http=code)
    if code == 200 and t:
        try: out.update(parse(t))
        except Exception as e: out['err'] = type(e).__name__
    return out


def run(limit, workers):
    L = listings(); done = set()
    if os.path.exists(HC):
        for ln in open(HC):
            try: j = json.loads(ln)
            except ValueError: continue
            if j.get('http') == 200: done.add(j['accession'])
    todo = [r for r in L.to_dict('records') if r['accession'] not in done][:limit or None]
    print('listings', len(L), 'done', len(done), 'todo', len(todo), flush=True)
    with open(HC, 'a') as f, ThreadPoolExecutor(workers) as ex:
        for i, o in enumerate(ex.map(fetch, todo)):
            with WL: f.write(json.dumps(o) + '\n'); f.flush()
            if i % 500 == 0: print(i, time.strftime('%H:%M'), flush=True)
    print('fetched', len(todo), flush=True)


def build():
    rec = {}
    for ln in open(HC):
        try: j = json.loads(ln)
        except ValueError: continue
        if j.get('http') == 200: rec[j['accession']] = j
    d = pd.DataFrame(list(rec.values()))
    d['acceptedAt'] = pd.to_datetime(d.acceptedAt, format='%Y%m%d%H%M%S', errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT')
    d['filedDate'] = pd.to_datetime(d.filedDate)
    d['available_at'] = edgar_release(d.acceptedAt, d.filedDate).dt.tz_convert('America/New_York').fillna(d.filedDate.dt.tz_localize('America/New_York') + pd.Timedelta(hours=23, minutes=59))
    try:
        tk = requests.get('https://www.sec.gov/files/company_tickers.json', headers=S.headers, timeout=60).json()
        m = {str(v['cik_str']): v['ticker'] for v in tk.values()}
    except Exception: m = {}
    d['ticker'] = d.targetCik.map(m)
    cols = ['form', 'accession', 'url', 'acceptedAt', 'filedDate', 'filerName', 'filerCik', 'targetName', 'targetCik', 'cusip',
            'percentOfClass', 'ticker', 'available_at']
    check_release(d, 'available_at', 'acceptedAt', 'sec_13d_filings_2004_2012_v1')
    d = d[cols].sort_values('available_at').reset_index(drop=True); d.to_parquet(OUT, index=False)
    print('built', len(d), d.filedDate.min().date(), d.filedDate.max().date(), {c: round(d[c].notna().mean() * 100, 1) for c in
          ('acceptedAt', 'cusip', 'percentOfClass', 'ticker', 'targetCik')})


if __name__ == '__main__':
    a = dict(x.lstrip('-').split('=', 1) for x in sys.argv[1:] if '=' in x)
    if 'build' in sys.argv[1:]: build()
    else: run(int(a.get('limit', 0)), int(a.get('workers', 3)))
