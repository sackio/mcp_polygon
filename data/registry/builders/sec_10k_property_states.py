#!/usr/bin/env python3
"""sec_10k_property_states_v1 (thread-tradedesk-112, supplychain weather): US-state mentions in each 10-K's Item 2 Properties.
Universe: sec_filings_index_2010 rows with form_type 10-K/10-K405/10-KT and a ticker (2010+, ~75k filings).
Per filing: ONE request for the complete submission .txt, streamed and cut at the end of the first <DOCUMENT> (the 10-K itself;
exhibits are never downloaded). Header gives ACCEPTANCE-DATETIME (available_at, America/New_York) and CONFORMED-PERIOD-OF-REPORT
(fiscal_year = its year). HTML is stripped; the Item 2 Properties section is the LONGEST span from an "Item 2 ... Properties" heading to
the next "Item 3" (the table-of-contents hit is short, so it loses; a combined "Items 1 and 2" heading counts as Item 2). If that span is under 300 chars, Item 1 Business is used instead
(section column says which). Counting: the 50 state names + District of Columbia (word-bounded, case-insensitive), plus 2-letter USPS
codes only in address form ("City, ST" or "ST 12345") because bare codes (IN, OR, ME, OK) are English words.
Cache: refdata/_cache_sec_10k_states.jsonl, one line per accession (resumable). SEC: <=4 req/s total for the fleet's IP, so GAP=0.3
and run it ALONE (not beside sec_merger_filings). Off-hours, nice 19.
-> refdata/sec_10k_property_states_v1.parquet: cik, ticker, fiscal_year, accession, available_at, section, state, mention_count.
usage: sec_10k_property_states.py [--limit=N] [--workers=3] | build"""
import os, re, sys, json, time, html, threading, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor

ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'; R = ROOT + 'data/refdata/'
OUT = R + 'sec_10k_property_states_v1.parquet'; HC = R + '_cache_sec_10k_states.jsonl'
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
LOCK = threading.Lock(); WL = threading.Lock(); LAST = [0.0]; GAP = 0.3
STATES = {'AL': 'Alabama', 'AK': 'Alaska', 'AZ': 'Arizona', 'AR': 'Arkansas', 'CA': 'California', 'CO': 'Colorado', 'CT': 'Connecticut',
          'DE': 'Delaware', 'DC': 'District of Columbia', 'FL': 'Florida', 'GA': 'Georgia', 'HI': 'Hawaii', 'ID': 'Idaho', 'IL': 'Illinois',
          'IN': 'Indiana', 'IA': 'Iowa', 'KS': 'Kansas', 'KY': 'Kentucky', 'LA': 'Louisiana', 'ME': 'Maine', 'MD': 'Maryland',
          'MA': 'Massachusetts', 'MI': 'Michigan', 'MN': 'Minnesota', 'MS': 'Mississippi', 'MO': 'Missouri', 'MT': 'Montana',
          'NE': 'Nebraska', 'NV': 'Nevada', 'NH': 'New Hampshire', 'NJ': 'New Jersey', 'NM': 'New Mexico', 'NY': 'New York',
          'NC': 'North Carolina', 'ND': 'North Dakota', 'OH': 'Ohio', 'OK': 'Oklahoma', 'OR': 'Oregon', 'PA': 'Pennsylvania',
          'RI': 'Rhode Island', 'SC': 'South Carolina', 'SD': 'South Dakota', 'TN': 'Tennessee', 'TX': 'Texas', 'UT': 'Utah',
          'VT': 'Vermont', 'VA': 'Virginia', 'WA': 'Washington', 'WV': 'West Virginia', 'WI': 'Wisconsin', 'WY': 'Wyoming'}
# longest names first so "West Virginia" is consumed before "Virginia", "New Mexico" before nothing shorter, etc.
NAME_RE = re.compile(r'\b(' + '|'.join(sorted((re.escape(v) for v in STATES.values()), key=len, reverse=True)) + r')\b', re.I)
CODE_RE = re.compile(r'(?:,\s*(' + '|'.join(STATES) + r')\b(?!\s*[a-z]))|(?:\b(' + '|'.join(STATES) + r')\s+\d{5}\b)')
N2C = {v.lower(): k for k, v in STATES.items()}
I2 = re.compile(r'(?:item\s*2\s*[\.\:\-–—]*\s*(?:description\s+of\s+)?propert)|(?:items?\s*1\s*(?:and|&|,)\s*2\b)', re.I)
I3 = re.compile(r'item\s*3\b', re.I)
I1 = re.compile(r'item\s*1\s*[\.\:\-–—]*\s*business', re.I)
I1E = re.compile(r'item\s*(?:1a|1b|2)\s*[\.\:\-–—]', re.I)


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
                    if '</DOCUMENT>' in s or n > 4_000_000: break  # Item 2 sits in the first ~1-2 MB even of inline-XBRL 10-Ks
                return 200, ''.join(buf)
        except requests.RequestException: time.sleep(5 * (a + 1))
    return None, ''


def tag(t, k):
    m = re.search(r'<' + k + r'>([^\n<]*)', t) or re.search(k + r':\s*([^\n]*)', t); return m.group(1).strip() if m else None


def section(text, start, end, minlen):
    best = ''
    for m in start.finditer(text):
        e = end.search(text, m.end()); s = text[m.start():e.start() if e else m.start() + 60000]
        if len(s) > len(best): best = s
    return best if len(best) >= minlen else ''


def count(s):
    c = {}
    for m in NAME_RE.finditer(s): k = N2C[m.group(1).lower()]; c[k] = c.get(k, 0) + 1
    for m in CODE_RE.finditer(s): k = m.group(1) or m.group(2); c[k] = c.get(k, 0) + 1
    return c


def one(r):
    st, t = get_doc(r['filing_url'])
    out = {'accession': r['accession_number'], 'cik': r['cik'], 'ticker': r['ticker'], 'http': st}
    if st != 200: return out
    hdr = t[:20000]; out['accept'] = tag(hdr, 'ACCEPTANCE-DATETIME'); out['period'] = tag(hdr, 'CONFORMED PERIOD OF REPORT') or tag(hdr, 'PERIOD')
    body = html.unescape(re.sub(r'<[^>]+>', ' ', t)); body = re.sub(r'[\s\xa0]+', ' ', body)
    s = section(body, I2, I3, 300); out['section'] = 'item2'  # incl. combined "Items 1 and 2. Business and Properties"
    if not s: s = section(body, I1, I1E, 300); out['section'] = 'item1' if s else 'none'
    out['states'] = count(s); out['section_chars'] = len(s)
    return out


def todo(limit):
    d = pd.read_parquet(R + 'sec_filings_index_2010.parquet', columns=['cik', 'form_type', 'filing_url', 'accession_number', 'ticker'],
                        filters=[('form_type', 'in', ['10-K', '10-K405', '10-KT'])])
    d = d[d.ticker.fillna('') != ''].drop_duplicates('accession_number')
    done = set()
    if os.path.exists(HC):
        for ln in open(HC):
            try: j = json.loads(ln)
            except Exception: continue
            if j.get('http') == 200 or j.get('http') in (403, 404): done.add(j['accession'])
    d = d[~d.accession_number.isin(done)].sort_values('accession_number')
    return d.head(limit) if limit else d


def build():
    rows = {}
    for ln in open(HC):
        try: j = json.loads(ln)
        except Exception: continue
        if j.get('http') == 200: rows[j['accession']] = j
    rec = []
    for j in rows.values():
        a = pd.Timestamp(j['accept'], tz='America/New_York') if j.get('accept') and len(j['accept']) == 14 else pd.NaT
        fy = int(j['period'][:4]) if j.get('period') and j['period'][:4].isdigit() else None
        for st, n in (j.get('states') or {}).items():
            rec.append((j['cik'], j['ticker'], fy, j['accession'], a, j['section'], st, n))
    d = pd.DataFrame(rec, columns=['cik', 'ticker', 'fiscal_year', 'accession', 'available_at', 'section', 'state', 'mention_count'])
    d['available_at'] = pd.to_datetime(d.available_at, utc=True)
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
    print('built', len(d), 'filings', d.accession.nunique(), 'of', len(rows), 'states', d.state.nunique(), d.available_at.min(), d.available_at.max())


def main():
    if sys.argv[1:] == ['build']: return build()
    a = dict(x.lstrip('-').split('=') for x in sys.argv[1:] if '=' in x)
    d = todo(int(a.get('limit', 0))); print('todo', len(d), flush=True)
    n = 0
    with ThreadPoolExecutor(int(a.get('workers', 3))) as ex:
        for o in ex.map(one, d.to_dict('records')):
            with WL: open(HC, 'a').write(json.dumps(o) + '\n')
            n += 1
            if n % 500 == 0: print(n, time.strftime('%H:%M'), flush=True)
    print('fetched', n, flush=True)


if __name__ == '__main__': main()
