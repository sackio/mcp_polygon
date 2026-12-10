#!/usr/bin/env python3
"""alpaca_margin_rate_v1: Alpaca's published default margin lending rate, point in time, as DATA (quantum-navigator ASSIGN 12-10
a6517b1a item 4, memo 8adf009b: qf-library cost_model.rs hard-codes margin_bps_year 650 from the 2026-10-12 schedule; plan:P20).
SOURCE: Alpaca's Brokerage Fee Schedule PDF, https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf
  backfill  every distinct capture the Internet Archive holds (CDX, collapse=digest), fetched raw (id_), kept under
            refdata/alpaca_fee_schedule_pdfs/<YYYYmmddHHMMSS>.pdf so the parse is reproducible;
  forward   the live URL, fetched each run; a new row only when its sha256 differs from the newest kept document.
known_at = the archive's capture time (backfill) or our fetch time (forward): when that text is PROVEN published, late never early
(the PDF's own "Revised MM/DD/YYYY" is kept as revised_date, information only: an effective date printed by the publisher is not
proof anyone could read it then). Before the first capture (2021-03-18) the store has no row: a replay before it gets no rate, never
a guessed one.
PARSE (on whitespace-compacted text, first rule that fires, recorded per row in parse_rule): "Default Margin Lending Interest
Rate ... N%" (2026); the schedule's single "N%*" token (2021-2023); the first "N%" after "Margin Lending Interest Rate" that is not the
Elite 100k rate (2024-2026); a 2022-09 PDF whose embedded font is shifted 29 code points, decoded only when the decode yields
"Alpaca". A document no rule resolves is REFUSED, never guessed. Columns: broker, known_at, margin_rate_pct, margin_bps_year, revised_date,
parse_rule, doc_sha256, source (wayback:<ts> | live), source_url. One row per distinct document (latest_per [broker]).
APPEND-ONLY: stored rows must be an exact subset of the new derivation, else REFUSED. Usage: alpaca_margin_rate_v1.py [--no-live]"""
import argparse, hashlib, json, os, re, sys, time, urllib.request, pandas as pd, pypdf, io
ap = argparse.ArgumentParser(); ap.add_argument('--no-live', action='store_true'); a = ap.parse_args()
RD = os.environ.get('MARGIN_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
PDFS = os.environ.get('MARGIN_PDF_DIR') or os.path.join(RD, 'alpaca_fee_schedule_pdfs')
OUT = os.path.join(RD, 'alpaca_margin_rate_v1.parquet')
URL = 'https://files.alpaca.markets/disclosures/library/BrokFeeSched.pdf'
UA = {'User-Agent': 'qf-data-refdata/1.0'}
COLS = ['broker', 'known_at', 'margin_rate_pct', 'margin_bps_year', 'revised_date', 'parse_rule', 'doc_sha256', 'source', 'source_url']
os.makedirs(PDFS, exist_ok=True)


def get(u, tries=4):
    for i in range(tries):
        try: return urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=90).read()
        except Exception as e:
            if i == tries - 1: raise
            time.sleep(10 * (i + 1))


def parse(b):
    t = ' '.join(p.extract_text() or '' for p in pypdf.PdfReader(io.BytesIO(b)).pages)
    rv = re.search(r'Revised\s+(\d{1,2})/(\d{1,2})/(\d{4})', t)
    revised = f'{rv.group(3)}-{int(rv.group(1)):02d}-{int(rv.group(2)):02d}' if rv else None
    z = re.sub(r'\s+', '', t)                                  # layouts space the words differently; match on the compacted text
    d = re.findall(r'DefaultMarginLendingInterestRate[^%]{0,200}?(\d+(?:\.\d+)?)%', z)
    if d: return float(d[0]), revised, 'default_margin_lending_rate'
    star = re.findall(r'(?<![\d.$])(\d+(?:\.\d+)?)\s*%\*', t)   # on the UNcompacted text: compaction glues '$5' onto '6.25'
    if len(set(star)) == 1: return float(star[0]), revised, 'single_pct_star'
    m = re.search(r'(?<!Elite100k)MarginLendingInterestRate', z)
    if m:
        a2 = re.search(r'(\d+(?:\.\d+)?)%', z[m.end():m.end() + 400])
        if a2: return float(a2.group(1)), revised, 'first_pct_after_phrase'
    # one 2022-09 layout embeds its font shifted by 29 code points ('$OSDFD' = 'Alpaca'): decode, prove the decode, re-apply the star rule
    sh = ''.join(chr(ord(c) + 29) if ord(c) < 0x60 else c for c in z)
    if 'Alpaca' in sh:
        star = re.findall(r'(?<![\d.$])(\d+(?:\.\d+)?)%', sh)
        if len(set(star)) == 1: return float(star[0]), revised, 'font_shift29_single_pct'
    raise ValueError('no unambiguous rate')


docs = []   # (known_at, source, url, bytes)
cdx = json.loads(get('http://web.archive.org/cdx/search/cdx?url=' + URL + '&output=json&fl=timestamp,digest&filter=statuscode:200&collapse=digest'))
for ts, dig in cdx[1:]:
    f = os.path.join(PDFS, ts + '.pdf')
    if not os.path.exists(f):
        b = get(f'http://web.archive.org/web/{ts}id_/{URL}')
        if not b.startswith(b'%PDF'): sys.exit(f'REFUSED: wayback {ts} is not a PDF')
        open(f + '.part', 'wb').write(b); os.replace(f + '.part', f); time.sleep(2)
    docs.append((pd.Timestamp(ts, tz='UTC'), f'wayback:{ts}', f'http://web.archive.org/web/{ts}/{URL}', open(f, 'rb').read()))
print('wayback captures', len(docs), flush=True)
old = pd.read_parquet(OUT)[COLS] if os.path.exists(OUT) else pd.DataFrame(columns=COLS)
for r in old[old.source == 'live'].itertuples(index=False):   # forward rows: their bytes are kept, re-derive from them
    docs.append((pd.Timestamp(r.known_at), 'live', URL, open(os.path.join(PDFS, 'live-' + r.doc_sha256[:16] + '.pdf'), 'rb').read()))
if not a.no_live:
    b = get(URL); h = hashlib.sha256(b).hexdigest()
    if b.startswith(b'%PDF') and h not in {hashlib.sha256(x[3]).hexdigest() for x in docs}:
        f = os.path.join(PDFS, 'live-' + h[:16] + '.pdf'); open(f + '.part', 'wb').write(b); os.replace(f + '.part', f)
        docs.append((pd.Timestamp.now(tz='UTC').floor('s'), 'live', URL, b))
rows, seen = [], set()
for k, src, u, b in sorted(docs, key=lambda x: x[0]):
    h = hashlib.sha256(b).hexdigest()
    if h in seen: continue          # the same bytes captured again later prove nothing new
    seen.add(h)
    try: pct, rev, rule = parse(b)
    except ValueError as e: sys.exit(f'REFUSED: {src}: {e}')
    rows.append(dict(broker='alpaca_default', known_at=k, margin_rate_pct=pct, margin_bps_year=round(pct * 100, 4), revised_date=rev,
                     parse_rule=rule, doc_sha256=h, source=src, source_url=u))
new = pd.DataFrame(rows, columns=COLS); new['known_at'] = pd.to_datetime(new.known_at, utc=True).astype('datetime64[us, UTC]')
k = ['broker', 'known_at']
if len(old):
    old['known_at'] = pd.to_datetime(old.known_at, utc=True).astype('datetime64[us, UTC]')
    m = old.merge(new, on=k, how='left', suffixes=('_o', ''), indicator=True)
    if (m._merge != 'both').any(): sys.exit(f'REFUSED: {int((m._merge != "both").sum())} stored rows not in the new derivation')
    for c in [c for c in COLS if c not in k]:
        p, q = m[c + '_o'].astype('object'), m[c].astype('object'); d = ~((p == q) | (p.isna() & q.isna()))
        if d.any(): sys.exit(f'REFUSED: column {c} differs on {int(d.sum())} stored rows')
new = new.sort_values(k).reset_index(drop=True)
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print(new[['known_at', 'margin_rate_pct', 'revised_date', 'parse_rule', 'source']].to_string())
print('margin_rate rows', len(new), 'changes', int((new.margin_rate_pct != new.margin_rate_pct.shift()).sum()))
