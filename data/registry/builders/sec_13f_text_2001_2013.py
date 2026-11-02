#!/usr/bin/env python3
"""sec_13f_holdings_2001_2013_v1 (thread-tradedesk-105, crowd f13unwind): 13F-HR and 13F-HR/A information tables from the TEXT era,
filed 2001-01-01..2013-05-19 (sec_13f_holdings/ starts with the XML era, filed 2013-05-20), in sec_13f_holdings' columns plus provenance.
Universe: EDGAR full-index form.idx per quarter (cached in .cache/edgar_full_index/). Per filing: ONE request for the complete submission .txt.
Header: ACCEPTANCE-DATETIME (America/New_York) -> available_at; CONFORMED PERIOD OF REPORT; FILER CIK / COMPANY CONFORMED NAME.
Amendment type from the cover page check box ("[X] is a restatement" -> RESTATEMENT, "[X] adds new holdings entries" -> NEW HOLDINGS).
Table rows: any line holding a CUSIP whose CHECK DIGIT validates (9 chars, or 6-2-1 split by spaces or dashes). The first two numbers
after the CUSIP are value (x$1000, as the form requires) and shares/principal; when the row wraps, the next line is joined. HTML tags stripped.
issuer = the text before the CUSIP on that line (issuer name AND title of class, not split: column widths vary by filer); title_class = None.
value_usd = reported value x 1000. unit_suspect = the filing's median implied price (value_usd/shares) is > $5,000 or < $0.05, i.e. the filer
likely reported dollars, not thousands (or swapped columns): kept, not corrected.
superseded = True on rows of a filing that a later RESTATEMENT for the same manager_cik + period_of_report replaces (by acceptance order).
To avoid double counting: drop superseded rows; NEW HOLDINGS amendments ADD to the original.
Cache: refdata/_cache_sec13f_text/ (done.jsonl + per-quarter row parts), resumable. SEC: <=4 req/s for the fleet's IP, GAP=0.3, run ALONE
among SEC builders. usage: sec_13f_text_2001_2013.py [--sample=N] | build      -> refdata/sec_13f_holdings_2001_2013_v1.parquet
"""
import os, re, sys, json, time, glob, html, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'; IX = ROOT + '.cache/edgar_full_index/'
C = R + '_cache_sec13f_text/'; DONE = C + 'done.jsonl'; OUT = R + 'sec_13f_holdings_2001_2013_v1.parquet'
FORMS = {'13F-HR', '13F-HR/A'}; END = '2013-05-20'
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
LAST = [0.0]; GAP = 0.3
ROW = re.compile(r'^(.+?)\s{2,}(.+?)\s{2,}(\d+)\s+(\d{4}-\d{2}-\d{2})\s+(edgar/\S+)\s*$')
CUS = re.compile(r'(?<![0-9A-Za-z])([0-9A-Z]{6})[ \-]?([0-9A-Z]{2})[ \-]?([0-9])(?![0-9A-Za-z])')
NUM = re.compile(r'(?<![\w.])\$?\(?(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\)?(?![\w])')
TAG = re.compile(r'<[^>]+>')


def cusip_ok(c):
    s = 0
    for i, ch in enumerate(c[:8]):
        v = int(ch) if ch.isdigit() else (ord(ch) - 55 if ch.isalpha() else {'*': 36, '@': 37, '#': 38}.get(ch, -100))
        if i % 2: v *= 2
        s += v // 10 + v % 10
    return (10 - s % 10) % 10 == int(c[8])


def get_doc(url):
    for a in range(6):
        w = LAST[0] + GAP - time.time()
        if w > 0: time.sleep(w)
        LAST[0] = time.time()
        try:
            r = S.get(url, timeout=180)
            if r.status_code == 429: time.sleep(600); continue  # SEC blocks the IP ~10 min once over 10/s
            if r.status_code >= 500: time.sleep(5 * (a + 1)); continue
            return r.status_code, (r.content.decode('latin-1') if r.ok else '')
        except requests.RequestException: time.sleep(5 * (a + 1))
    return None, ''


def listings():
    rows = []
    for y in range(2001, 2014):
        for q in range(1, 5):
            if (y, q) > (2013, 2): break
            f = f'{IX}form_{y}Q{q}.idx'
            if not os.path.exists(f):
                code, t = get_doc(f'https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx')
                if code != 200: raise RuntimeError(f'index {y}Q{q} http {code}')
                open(f + '.part', 'w', encoding='latin-1', errors='replace').write(t); os.replace(f + '.part', f)
            for ln in open(f, encoding='latin-1'):
                m = ROW.match(ln)
                if m and m.group(1).strip() in FORMS and m.group(4) < END:
                    rows.append((f'{y}Q{q}', m.group(1).strip(), m.group(4), m.group(5)))
    d = pd.DataFrame(rows, columns=['q', 'form', 'filedDate', 'file'])
    d['accession'] = d.file.str.extract(r'(\d{10}-\d{2}-\d{6})')[0]
    return d.drop_duplicates('accession').reset_index(drop=True)


def hdr(t, k):
    m = re.search(r'^\s*' + k + r':\s*(.+)$', t, re.M); return m.group(1).strip() if m else None


def parse(t):
    h = t[:t.find('</SEC-HEADER>')] if '</SEC-HEADER>' in t else t[:5000]
    flr = h[h.find('FILER:'):] if 'FILER:' in h else h
    meta = dict(accept=(re.search(r'<ACCEPTANCE-DATETIME>(\d{14})', t) or [None, None])[1], period=hdr(h, 'CONFORMED PERIOD OF REPORT'),
                manager_name=hdr(flr, 'COMPANY CONFORMED NAME'), manager_cik=hdr(flr, 'CENTRAL INDEX KEY'))
    body = html.unescape(TAG.sub(' ', t[len(h):]))
    rs = re.search(r'\[\s*[Xx]\s*\]\s*is\s+a\s+restatement', body); an = re.search(r'\[\s*[Xx]\s*\]\s*adds\s+new\s+holdings', body)
    meta['amendment_type'] = 'RESTATEMENT' if rs else ('NEW HOLDINGS' if an else None)
    lines = body.split('\n'); out = []
    for i, ln in enumerate(lines):
        for m in CUS.finditer(ln.upper()):
            c = ''.join(m.groups())
            if not any(ch.isdigit() for ch in c[:6]) or not cusip_ok(c): continue
            rest = ln[m.end():]; nums = NUM.findall(rest)
            if len(nums) < 2 and i + 1 < len(lines): rest = rest + ' ' + lines[i + 1]; nums = NUM.findall(rest)
            if len(nums) < 2: continue
            vk, sh = int(nums[0].replace(',', '')), int(nums[1].replace(',', ''))
            if vk >= 10**13 or sh >= 10**13: continue   # run-together digits (int64 overflow killed the fetch 2026-10-31); no real 13F line is this large
            up = rest.upper()
            out.append(dict(issuer=re.sub(r'\s+', ' ', ln[:m.start()]).strip(' |$') or None, cusip=c,
                            value_k=vk, shares=sh,
                            share_type='PRN' if re.search(r'\bPRN\b', up) else 'SH',
                            put_call='PUT' if re.search(r'\bPUT\b', up) else ('CALL' if re.search(r'\bCALL\b', up) else None),
                            discretion=next((k for k in ('SOLE', 'SHARED', 'DEFINED', 'OTHER') if re.search(r'\b' + k + r'\b', up)), None)))
            break
    return meta, out


def fetch(limit=None):
    os.makedirs(C, exist_ok=True); L = listings()
    done = {json.loads(l)['accession'] for l in open(DONE)} if os.path.exists(DONE) else set()
    todo = L[~L.accession.isin(done)]
    if limit: todo = todo.sample(min(limit, len(todo)), random_state=7)
    print('filings', len(L), 'done', len(done), 'todo', len(todo), flush=True)
    buf, meta, n = [], [], 0
    def flush():
        if buf: pd.DataFrame(buf).to_parquet(C + f'rows_{time.strftime("%Y%m%d%H%M%S")}_{n}.parquet', index=False)
        with open(DONE, 'a') as f:
            for x in meta: f.write(json.dumps(x) + '\n')
        buf.clear(); meta.clear()
    for r in todo.itertuples():
        code, t = get_doc('https://www.sec.gov/Archives/' + r.file)
        if code != 200: meta.append(dict(accession=r.accession, http=code, n=0)); continue
        m, rows = parse(t); n += 1
        base = dict(accession=r.accession, form=r.form, filed=r.filedDate, **m)
        buf.extend({**base, **x} for x in rows); meta.append(dict(base, http=200, n=len(rows)))
        if n % 200 == 0: flush(); print('n', n, 'last', r.q, flush=True)
    flush(); print('fetch done', n, flush=True)


def build():
    d = pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(C + 'rows_*.parquet'))], ignore_index=True)
    d = d.drop_duplicates(['accession', 'cusip', 'value_k', 'shares', 'put_call', 'issuer'])
    d['manager_cik'] = pd.to_numeric(d.manager_cik, errors='coerce').astype('Int64')
    d['filed'] = pd.to_datetime(d.filed); d['period_of_report'] = pd.to_datetime(d.period, format='%Y%m%d', errors='coerce')
    acc = pd.to_datetime(d.accept, format='%Y%m%d%H%M%S', errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT')
    d['available_at'] = acc.fillna(d.filed.dt.tz_localize('America/New_York') + pd.Timedelta(hours=23, minutes=59)).dt.tz_convert('UTC')
    d['value_usd'] = d.value_k * 1000; d['submission_type'] = d.form; d['title_class'] = None
    px = (d.value_usd / d.shares.where(d.shares > 0)).groupby(d.accession).median()
    d['unit_suspect'] = d.accession.map((px > 5000) | (px < 0.05)).fillna(False)
    f = d.drop_duplicates('accession')[['accession', 'manager_cik', 'period_of_report', 'amendment_type', 'available_at']]
    rst = f[f.amendment_type.eq('RESTATEMENT')]
    j = f.merge(rst, on=['manager_cik', 'period_of_report'], suffixes=('', '_r'))
    sup = set(j[(j.available_at_r > j.available_at) & (j.accession_r != j.accession)].accession)
    d['superseded'] = d.accession.isin(sup)
    cols = ['accession', 'manager_cik', 'manager_name', 'submission_type', 'amendment_type', 'filed', 'period_of_report', 'issuer', 'title_class',
            'cusip', 'value_usd', 'shares', 'share_type', 'put_call', 'discretion', 'unit_suspect', 'superseded', 'available_at']
    d = d[cols].sort_values(['available_at', 'accession']).reset_index(drop=True); d.to_parquet(OUT, index=False)
    m = pd.DataFrame([json.loads(l) for l in open(DONE)]); m['y'] = m.filed.str[:4]
    s = m[m.http == 200].groupby('y').agg(filings=('accession', 'size'), zero_rows=('n', lambda x: round((x == 0).mean(), 3)), rows=('n', 'sum'))
    print('rows', len(d), 'filings', d.accession.nunique(), 'superseded', int(d.superseded.sum()), 'unit_suspect filings',
          int(d.drop_duplicates('accession').unit_suspect.sum()), '\n', s.to_string(), flush=True)


if __name__ == '__main__':
    a = sys.argv[1:]
    if a and a[0] == 'build': build()
    else: fetch(next((int(x.split('=')[1]) for x in a if x.startswith('--sample=')), None))
