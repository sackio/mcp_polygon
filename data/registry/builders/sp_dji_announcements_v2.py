#!/usr/bin/env python3
"""sp_dji_index_announcements_v2 (thread-tradedesk-110): v1 + parsed rows for the pre-2020 releases v1 left unparsed (action/ticker null).
v1's text column is cut at 2,485 chars, so each unparsed release is re-fetched in full from its PR Newswire url (html cached in .cache/spdji_html/).
Parsing: the release's summary tables ('S&P 500 INDEX – <effective date>' then ADDED/DELETED rows of COMPANY | SECTOR | SUB-INDUSTRY) give index,
effectiveDate, action, company, sector; ticker comes from the prose '(NYSE: XXX)' next to that company's name. parse_method = apis (v1 rows) | html_table.
Releases with no summary table (pension reports, methodology notes, ...) keep one row with action null and parse_method 'no_table'."""
import os, re, io, html, hashlib, time, requests, pandas as pd

R = '/mnt/nas/data/code/forks/mcp_polygon/'; D = R + 'data/refdata/'; C = R + '.cache/spdji_html/'
UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36'
IDX = {'S&P 500': 'S&P 500', 'S&P MIDCAP 400': 'S&P MidCap 400', 'S&P SMALLCAP 600': 'S&P SmallCap 600', 'S&P 100': 'S&P 100',
       'DOW JONES INDUSTRIAL AVERAGE': 'DJIA', 'DOW JONES UTILITY AVERAGE': 'DJUA', 'DOW JONES TRANSPORTATION AVERAGE': 'DJTA',
       'S&P 400': 'S&P MidCap 400', 'S&P 600': 'S&P SmallCap 600', 'S&P MIDCAP 500': 'S&P MidCap 400'}  # last three: S&P DJI's own header typos
HDR = re.compile(r'^\s*(.+?)\s+INDEX\s*[–—\-]+\s*([A-Z][a-z]+\.? \d{1,2}, \d{4})', re.I)
TK = re.compile(r'([A-Z][\w&.,\'’\- ]{1,80}?)\s*\(\s*(?:NYSE|NASD|NASDAQ|Nasdaq|NYSE MKT|NYSE American|NYSE Arca|AMEX|NYSEArca|BATS|Cboe BZX)\s*:\s*([A-Z][A-Z.]{0,6})(?:wi|WI)?\s*\)')  # 'PNRwi' = when-issued
SUF = re.compile(r'\b(inc|corp|corporation|co|company|plc|ltd|llc|lp|l\.p|n\.v|nv|s\.a|sa|ag|holdings?|group|the|class [a-z])\b\.?', re.I)


def norm(s): return re.sub(r'[^a-z0-9]', '', SUF.sub('', str(s).lower()))


def page(u):
    os.makedirs(C, exist_ok=True); f = C + hashlib.sha1(u.encode()).hexdigest() + '.html'
    if os.path.exists(f): return open(f, encoding='utf-8').read()
    for a in range(4):
        try:
            r = requests.get(u, headers={'User-Agent': UA}, timeout=60)
            if r.ok:
                t = r.content.decode('utf-8', errors='replace'); open(f, 'w', encoding='utf-8').write(t); time.sleep(1); return t
            if r.status_code in (403, 404, 410): return None
        except requests.RequestException: pass
        time.sleep(5 * (a + 1))
    return None


def cell(c): return re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', c))).strip()


def tables(t):  # no lxml/html5lib on the host: plain regex over <table>/<tr>/<td|th>, header text carried across a colspan row
    out = []
    for tb in re.findall(r'<table.*?</table>', t, flags=re.S | re.I):
        rows = [[cell(c) for c in re.findall(r'<t[dh][^>]*>(.*?)</t[dh]>', tr, flags=re.S | re.I)] for tr in re.findall(r'<tr.*?</tr>', tb, flags=re.S | re.I)]
        rows = [r for r in rows if r]
        if rows: out.append(pd.DataFrame([r + [''] * (4 - len(r)) for r in rows]))
    return out


def body(t):  # article only: the page also carries a related-news sidebar quoting other S&P DJI releases
    i = t.find('release-body')
    if i < 0: return t
    j = t.find('</article>', i); return t[i:j if j > 0 else i + 80000]


def parse(t):
    body = re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', re.sub(r'<script.*?</script>|<style.*?</style>', '', t, flags=re.S))))
    tick = {}
    for n, k in TK.findall(body):
        n = re.split(r'\.\s+|;|,|\bconstituents?\b|\breplace\b|\bwith\b|\band\b', n)[-1].strip()  # lazy match starts at the sentence's first capital
        if norm(n): tick.setdefault(norm(n), k)
    T = tables(t)
    out = []
    for x in T:
        if len(x) > 1 and str(x.iloc[0, 0]).strip().lower() == 'effective date':  # 2020+ layout: Effective Date | Index Name | Action | Company Name | Ticker | GICS Sector
            eff = None
            for row in x.iloc[1:].itertuples(index=False):
                row = [str(c).strip() for c in row] + [''] * 6
                if row[0]: eff = pd.to_datetime(row[0].replace('.', ''), errors='coerce')
                if row[2] not in ('Addition', 'Deletion') or not row[3]: continue
                out.append({'index': IDX.get(row[1].upper(), row[1]), 'effectiveDate': eff.date() if eff is not None and pd.notna(eff) else None,
                            'action': row[2], 'company': row[3], 'ticker': row[4] or tick.get(norm(row[3])), 'sector': row[5] or None})
            continue
        m = HDR.match(str(x.iloc[0, 0])) if len(x) else None
        if not m: continue
        ix = IDX.get(m.group(1).strip().upper(), m.group(1).strip()); eff = pd.to_datetime(m.group(2).replace('.', ''), errors='coerce')
        act = None
        for row in x.iloc[1:].itertuples(index=False):
            a = str(row[0]).strip().upper()
            if a in ('ADDED', 'DELETED'): act = 'Addition' if a == 'ADDED' else 'Deletion'
            co = str(row[1]).strip() if len(row) > 1 else ''
            if act is None or co in ('', 'nan', 'COMPANY'): continue
            nc = norm(co); tk = tick.get(nc) or next((v for k, v in tick.items() if k and nc and (k.startswith(nc) or nc.startswith(k))), None) \
                or next((v for k, v in tick.items() if len(k) >= 5 and len(nc) >= 5 and (k in nc or nc in k)), None)
            out.append({'index': ix, 'effectiveDate': eff.date() if pd.notna(eff) else None, 'action': act, 'company': co,
                        'ticker': tk, 'sector': str(row[2]).strip() if len(row) > 2 else None})
    return out


PR = re.compile(r'([A-Z][\w&.,\'’\- ]{1,80}?)\s*\(\s*(?:NYSE|NASD|NASDAQ|Nasdaq)\s*:\s*([A-Z][A-Z.]{0,6})\s*\)\s*will replace\s+([A-Z][\w&.,\'’\- ]{1,80}?)\s*\(\s*(?:NYSE|NASD|NASDAQ|Nasdaq)\s*:\s*([A-Z][A-Z.]{0,6})\s*\)\s*in the\s+(Dow Jones Industrial Average|Dow Jones Transportation Average|Dow Jones Utility Average|S&P 500|S&P MidCap 400|S&P SmallCap 600|S&P 100)')
EFF = re.compile(r'(prior to the open|after the close) of trading on (?:[A-Z][a-z]+day), ([A-Z][a-z]+\.? \d{1,2})(?:, (\d{4}))?')


def prose(t, ann):  # 'A (NYSE: X) will replace B (NYSE: Y) in the <index>' -> Addition/Deletion pairs; effectiveDate = the named trading day
    b = re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', re.sub(r'<script.*?</script>|<style.*?</style>', '', t, flags=re.S))))
    e = EFF.search(b); eff = None
    if e:
        a = pd.Timestamp(ann); y = int(e.group(3)) if e.group(3) else a.year
        eff = pd.to_datetime(f'{e.group(2).replace(".", "")} {y}', errors='coerce')
        if pd.notna(eff) and not e.group(3) and eff.date() < a.date() - pd.Timedelta(days=30): eff = eff + pd.DateOffset(years=1)
        eff = eff.date() if pd.notna(eff) else None
    out = []
    for m in PR.finditer(b):
        ix = IDX.get(m.group(5).upper(), m.group(5))
        a = re.split(r'\.\s+|;|,|\bconstituents?\b', m.group(1))[-1].strip(); d = re.split(r'\.\s+|;|,', m.group(3))[-1].strip()
        out += [{'index': ix, 'effectiveDate': eff, 'action': 'Addition', 'company': a, 'ticker': m.group(2), 'sector': None, 'pm': 'prose'},
                {'index': ix, 'effectiveDate': eff, 'action': 'Deletion', 'company': d, 'ticker': m.group(4), 'sector': None, 'pm': 'prose'}]
    return out


v1 = pd.read_parquet(D + 'sp_dji_index_announcements.parquet')
done = v1[v1.action.notna()].copy(); done['parse_method'] = 'apis'
todo = v1[v1.action.isna()].drop_duplicates('url')
rows, nofetch = [], 0
for r in todo.itertuples(index=False):
    base = r._asdict(); t = page(r.url); t = body(t) if t else t
    p = parse(t) if t else []
    if t is None: nofetch += 1
    if not p and t: p = prose(t, r.announcedAt)
    if not p: rows.append({**base, 'parse_method': 'no_table' if t else 'fetch_failed'}); continue
    for q in p: rows.append({**base, **{k: v for k, v in q.items() if k != 'pm'}, 'parse_method': 'prose' if q.get('pm') else 'html_table'})
new = pd.DataFrame(rows)
out = pd.concat([done, new[[c for c in done.columns]]], ignore_index=True).sort_values(['announcedAt', 'index', 'action'], kind='stable').reset_index(drop=True)
out.to_parquet(D + 'sp_dji_index_announcements_v2.parquet.part', index=False); os.replace(D + 'sp_dji_index_announcements_v2.parquet.part', D + 'sp_dji_index_announcements_v2.parquet')
h = new[new.parse_method.isin(['html_table', 'prose'])]
print('prose_rows', int((new.parse_method == 'prose').sum()), 'releases', len(todo), 'parsed', h.url.nunique(), 'no_table', int((new.parse_method == 'no_table').sum()), 'fetch_failed', nofetch,
      'rows', len(h), h.action.value_counts().to_dict(), 'ticker_missing', int(h.ticker.isna().sum()), h['index'].value_counts().to_dict())
