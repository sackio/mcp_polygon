#!/usr/bin/env python3
"""sec_exhibit21_pit_v1 (quantum-navigator 12-08, massive/p0ls, plan:P20): 10-K Exhibit 21 subsidiary lists, point in time.
Each row is visible from its 10-K's EDGAR DISSEMINATION (available_at, UTC): the acceptance itself if accepted before 17:30 ET on an SEC
business day (weekday, not a US federal holiday), else 06:00 ET of the next SEC business day (quantum-reviewer 449789f; same rule as
quantum-feed fundamentals_asfiled.disseminated and sec_fsds_pit_stamp.dissem). Wall-clock date arithmetic in America/New_York.
Universe: every cik that any sponsor_ticker_map_pit_v1 capture lists at medium or low confidence (the issuers a prefix match can
name), i.e. the issuers this dataset is a second signal for. Filings: form 10-K / 10-K405 / 10-KT (+ /A) from sec_filings_index_2010
(2010+) and EDGAR's quarterly full-index form.idx for 2003-2009.
Per filing: the filing index page (<acc>-index.htm: ACCEPTED time + document table), then each EX-21* document. Subsidiary names are
the first cell of each table row, else each text line, with list numbering, footnote marks and the jurisdiction tail (after a tab,
2+ spaces, or a trailing parenthetical of a place) left as written in `subsidiary_raw`; `subsidiary` is the cleaned name.
Cache: refdata/_cache_sec_exhibit21.jsonl, one line per accession (resumable). SEC: GAP between requests (default 0.15 s).
-> refdata/sec_exhibit21_pit_v1.parquet: cik, accession, form, filing_date, available_at, exhibit, doc_url, subsidiary_raw, subsidiary.
usage: sec_exhibit21_pit.py [fetch] [--limit=N] | build"""
import os, re, sys, json, time, html, glob, datetime as dt, requests, pandas as pd
from pandas.tseries.holiday import USFederalHolidayCalendar

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'sec_exhibit21_pit_v1.parquet'; HC = R + '_cache_sec_exhibit21.jsonl'
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
GAP = float(os.environ.get('SEC_GAP', '0.15')); LAST = [0.0]
ET = 'America/New_York'; FED = set(USFederalHolidayCalendar().holidays('1990-01-01', '2040-12-31').date)
def bday(d): return d.weekday() < 5 and d not in FED
def dissem(e):   # e: tz-aware America/New_York acceptance -> UTC dissemination
    if bday(e.date()) and e.time() < dt.time(17, 30): return e.tz_convert('UTC')
    d = e.date() + dt.timedelta(days=1)
    while not bday(d): d += dt.timedelta(days=1)
    return pd.Timestamp(dt.datetime.combine(d, dt.time(6, 0)), tz=ET).tz_convert('UTC')
FORMS = {'10-K', '10-K405', '10-KT', '10-K/A', '10-K405/A', '10-KT/A'}


def get(url):
    for a in range(6):
        w = LAST[0] + GAP - time.time()
        if w > 0: time.sleep(w)
        LAST[0] = time.time()
        try:
            r = S.get(url, timeout=60)
            if r.status_code == 429: time.sleep(120); continue
            if r.status_code >= 500: time.sleep(5 * (a + 1)); continue
            return r.status_code, (r.text if r.ok else '')
        except requests.RequestException: time.sleep(5 * (a + 1))
    return None, ''


def universe():
    c = set()
    for f in glob.glob(R + '_snapshots/sponsor_ticker_map_pit_v1/*.parquet'):
        d = pd.read_parquet(f, columns=['confidence', 'cik']); c |= set(d[d.confidence.isin(['medium', 'low'])].cik.dropna())
    return {str(x).zfill(10) for x in c}


def filings(ciks):
    s = pd.read_parquet(R + 'sec_filings_index_2010.parquet', columns=['cik', 'form_type', 'filing_date', 'accession_number'],
                        filters=[('form_type', 'in', sorted(FORMS))])   # 8M rows unfiltered OOMKilled a 2Gi pod
    s = s[s.form_type.isin(FORMS) & s.cik.astype(str).str.zfill(10).isin(ciks)]
    rows = [(str(c).zfill(10), f, str(d)[:10], a) for c, f, d, a in s.itertuples(index=False)]
    for y in range(2003, 2010):   # EDGAR full-index, fixed-width form.idx: form, company, cik, date, filename
        for q in (1, 2, 3, 4):
            st, t = get(f'https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx')
            if st != 200: print('full-index miss', y, q, st, flush=True); continue
            for ln in t.splitlines():
                m = re.match(r'^(\S+(?:/A)?)\s{2,}.*?\s(\d{1,10})\s+(\d{4}-\d{2}-\d{2})\s+(edgar/data/\S+)\s*$', ln)
                if m and m.group(1) in FORMS and m.group(2).zfill(10) in ciks:
                    acc = re.search(r'(\d{10}-\d{2}-\d{6})', m.group(4))
                    if acc: rows.append((m.group(2).zfill(10), m.group(1), m.group(3), acc.group(1)))
    return sorted(set(rows), key=lambda r: r[2])


def strip(t):
    t = re.sub(r'(?is)<(script|style).*?</\1>', ' ', t)
    return html.unescape(re.sub(r'<[^>]+>', ' ', t))


PLACE = re.compile(r'\s*\((?:a |an )?[A-Z][A-Za-z .,&-]*(?:corporation|company|limited liability company|partnership|organized|incorporated)?[^()]*\)\s*$')
def names(doc):
    out = []
    if re.search(r'(?i)<tr', doc):
        for tr in re.findall(r'(?is)<tr.*?</tr>', doc):
            cells = [re.sub(r'\s+', ' ', strip(c)).strip() for c in re.findall(r'(?is)<t[dh][^>]*>(.*?)</t[dh]>', tr)]
            cells = [c for c in cells if c and not re.fullmatch(r'[\d.()%*\s]+', c)]
            if cells: out.append(cells[0])
    if not out:
        for ln in strip(doc).splitlines():
            ln = re.split(r'\t|\s{3,}|\.{3,}', ln.strip())[0].strip()
            if ln: out.append(ln)
    res = []
    for raw in out:
        n = re.sub(r'^\s*(?:\d+[.)]|[-*•]|\(\w\))\s*', '', raw); n = re.sub(r'[*†‡]+$', '', n).strip(' ,;:')
        n = PLACE.sub('', n).strip(' ,;:')
        if 3 <= len(n) <= 150 and re.search(r'[A-Za-z]{3}', n) and not re.match(r'(?i)(name|legal name|entity name|subsidiar|jurisdiction|exhibit|list of|state or|percent|country|page|\d+$)', n):
            res.append((raw, n))
    return res


def fetch(limit=None):
    done = set()
    if os.path.exists(HC):
        for ln in open(HC): done.add(json.loads(ln)['accession'])
    fl = [r for r in filings(universe()) if r[3] not in done][:limit]
    print('filings to fetch', len(fl), 'cached', len(done), flush=True)
    with open(HC, 'a') as fh:
        for i, (cik, form, fd, acc) in enumerate(fl):
            base = f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace("-", "")}/'
            st, ix = get(base + f'{acc}-index.htm'); rec = {'cik': cik, 'accession': acc, 'form': form, 'filing_date': fd, 'status': st, 'docs': []}
            m = re.search(r'(?is)Accepted</div>\s*<div class="info">([^<]+)<', ix); rec['accepted'] = m.group(1).strip() if m else None
            for tr in re.findall(r'(?is)<tr.*?</tr>', ix):
                td = re.findall(r'(?is)<td[^>]*>(.*?)</td>', tr)
                if len(td) >= 4 and re.match(r'EX-21', strip(td[3]).strip(), re.I):
                    h = re.search(r'href="([^"]+)"', td[2])
                    if h:
                        u = 'https://www.sec.gov' + h.group(1) if h.group(1).startswith('/') else base + h.group(1)
                        s2, doc = get(u); rec['docs'].append({'exhibit': strip(td[3]).strip(), 'url': u, 'status': s2, 'names': names(doc) if s2 == 200 else []})
            fh.write(json.dumps(rec) + '\n'); fh.flush()
            if i % 200 == 0: print(i, cik, fd, acc, st, len(rec['docs']), sum(len(d['names']) for d in rec['docs']), flush=True)


def build():
    rows = []
    for ln in open(HC):
        r = json.loads(ln)
        if not r.get('accepted'): continue
        at = dissem(pd.Timestamp(r['accepted']).tz_localize(ET, ambiguous=True, nonexistent='shift_forward'))
        for d in r['docs']:
            for raw, n in d['names']:
                rows.append((r['cik'], r['accession'], r['form'], r['filing_date'], at, d['exhibit'], d['url'], raw, n))
    o = pd.DataFrame(rows, columns=['cik', 'accession', 'form', 'filing_date', 'available_at', 'exhibit', 'doc_url', 'subsidiary_raw', 'subsidiary'])
    assert o.available_at.notna().all()
    o = o.drop_duplicates(['accession', 'subsidiary']).sort_values(['available_at', 'cik', 'subsidiary']).reset_index(drop=True)
    tmp = OUT + '.tmp'; o.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    print('rows', len(o), 'filings', o.accession.nunique(), 'ciks', o.cik.nunique(), 'first', o.available_at.min(), 'last', o.available_at.max())


if __name__ == '__main__':
    a = sys.argv[1:]; lim = next((int(x.split('=')[1]) for x in a if x.startswith('--limit=')), None)
    if 'build' in a: build()
    else: fetch(lim)
