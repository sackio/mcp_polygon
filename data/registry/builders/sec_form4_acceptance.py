#!/usr/bin/env python3
"""sec_form4_acceptance_v1 (thread-tradedesk-16, factors): EDGAR ACCEPTANCE-DATETIME (America/New_York, to the second) per Form 4 accession,
for sec_insider_nonderiv rows with code='P', acquired_disposed='A', price_clean>0, available_at 2010-01-01..2025-12-31.
Source: each filing's .hdr.sgml under the issuer CIK. Answers cached in refdata/_cache_sec_form4_hdr.jsonl (resumable; re-run to fill fails).
-> refdata/sec_form4_acceptance_v1.parquet: accession, acceptance_datetime (tz America/New_York), filing_date, http, available_at
(America/New_York) = when a live reader can have the filing (_apis_util.edgar_release: acceptance + 5 min; 06:10 ET on the filing date if EDGAR
held it overnight; Form 4 is released the same evening, and its filing date says so; navigator eade2235 2026-12-23)."""
import os, re, sys, json, time, threading, requests, pandas as pd
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401  atomic .parquet writes
from _apis_util import edgar_release, check_release

R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
OUT = R + 'sec_form4_acceptance_v1.parquet'; HC = R + '_cache_sec_form4_hdr.jsonl'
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


def tag(t, k):
    m = re.search(r'<' + k + r'>([^\n<]*)', t); return m.group(1).strip() if m else None


def header(k):
    acc, cik = k
    r = get(f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace("-", "")}/{acc}.hdr.sgml')
    if r is None: return None
    if not r.ok: return {'k': [acc, int(cik)], 'http': r.status_code}
    return {'k': [acc, int(cik)], 'http': 200, 'accept': tag(r.text, 'ACCEPTANCE-DATETIME'), 'filed': tag(r.text, 'FILING-DATE')}


d = pd.read_parquet(R + 'sec_insider_nonderiv.parquet', columns=['accession', 'code', 'acquired_disposed', 'price_clean', 'available_at', 'issuer_cik'])
d = d[(d.code == 'P') & (d.acquired_disposed == 'A') & (d.price_clean > 0) & (d.available_at >= '2010-01-01') & (d.available_at < '2026-01-01')]
keys = sorted({(a, int(c)) for a, c in zip(d.accession, d.issuer_cik)}); keys = list({a: (a, c) for a, c in keys}.values())
done = set()
if os.path.exists(HC):
    for ln in open(HC):
        try: j = json.loads(ln)
        except ValueError: continue  # torn last line from a killed run
        done.add(j['k'][0]) if j.get('http') in (200, 404) else None
todo = [k for k in keys if k[0] not in done]; print('accessions', len(keys), 'todo', len(todo), flush=True)
with open(HC, 'a') as f, ThreadPoolExecutor(4) as ex:
    for i, j in enumerate(ex.map(header, todo)):
        if j is not None: f.write(json.dumps(j) + '\n')
        if i % 5000 == 0: f.flush(); print(i, time.strftime('%H:%M'), flush=True)
H = {}
for ln in open(HC):
    try: j = json.loads(ln)
    except ValueError: continue
    if j.get('http') == 200 or j['k'][0] not in H: H[j['k'][0]] = j
o = pd.DataFrame([{'accession': a, 'accept': v.get('accept'), 'filing_date': v.get('filed'), 'http': v.get('http')} for a, v in H.items() if a in {k[0] for k in keys}])
o['acceptance_datetime'] = pd.to_datetime(o.accept, format='%Y%m%d%H%M%S', errors='coerce').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT')
o['filing_date'] = pd.to_datetime(o.filing_date, format='%Y%m%d', errors='coerce')
o['available_at'] = edgar_release(o.acceptance_datetime, o.filing_date).dt.tz_convert('America/New_York')
check_release(o, 'available_at', 'acceptance_datetime', 'sec_form4_acceptance_v1')
o = o[['accession', 'acceptance_datetime', 'filing_date', 'http', 'available_at']].sort_values('acceptance_datetime')
o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('rows', len(o), 'of', len(keys), 'missing_acceptance', int(o.acceptance_datetime.isna().sum()), o.http.value_counts().to_dict(), flush=True)
