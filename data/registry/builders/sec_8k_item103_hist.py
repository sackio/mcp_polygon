"""sec_8k_item103_2004_2022_v1 (thread-tradedesk-20, short desk book 38 bk103-short): every 8-K / 8-K/A carrying Item 1.03
(Bankruptcy or Receivership), all SEC registrants, filed 2004-08-23 (8-K items began) .. 2022-02-08 (sec_8k_item103_v2 starts 2022-02-09).
Same columns as sec_8k_item103_v2.
Universe + items: SEC bulk submissions.zip (every CIK's filing history incl. the paginated -submissions-NNN files).
acceptance: the bulk zip's acceptanceDateTime is wrong by +-4/5 h on ~half of 8-Ks (tradedesk biotech audit 10-31), so each matched
filing's ACCEPTANCE-DATETIME (America/New_York) is re-read from the header of EDGAR's complete submission <accession>.txt (first 8 KB) (<=4 req/s, fleet SEC UA).
tickers: point-in-time, latest ticker_snapshots_monthend snap <= filed_date for the CIK (CS/ADRC, within 62 days), else ''.
sic: the CIK's CURRENT SIC (zip), not as-of. Scratch: ZIP env (default /tmp/claude-1000/submissions.zip), deleted by the caller.
usage: sec_8k_item103_hist.py"""
import os, re, io, json, sys, time, zipfile, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from _apis_util import edgar_release, check_release
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
IT = os.environ.get('ITEM', '1.03')   # ITEM/LO/HI/OUT/RPS env: same builder for any 8-K item (7.01 for thread-quantum-lab-9, 2026-11-07)
O = R + os.environ.get('OUT', 'sec_8k_item103_2004_2022_v1.parquet')
Z = os.environ.get('ZIP', '/tmp/claude-1000/submissions.zip')
S = requests.Session(); S.headers['User-Agent'] = 'ben@sack.io research'
LO, HI = os.environ.get('LO', '2004-08-23'), os.environ.get('HI', '2022-02-09')
GAP = 1.0 / float(os.environ.get('RPS', '4'))   # SEC fair use is 10 req/s

if not os.path.exists(Z):
    with S.get('https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip', stream=True, timeout=120) as r, open(Z + '.part', 'wb') as w:
        r.raise_for_status()
        for b in r.iter_content(1 << 22): w.write(b)
    os.replace(Z + '.part', Z); print('downloaded', os.path.getsize(Z), flush=True)
zf = zipfile.ZipFile(Z); names = set(zf.namelist())
rows = []


def take(cik, name, sic, f):
    for i, form in enumerate(f.get('form', [])):
        if form not in ('8-K', '8-K/A'): continue
        it = (f['items'][i] or '').split(',')
        if IT not in it or not (LO <= f['filingDate'][i] < HI): continue
        rows.append(dict(accession=f['accessionNumber'][i], form=form, cik=cik, company=name, filed_date=f['filingDate'][i],
                         items=';'.join(it), other_items=';'.join(x for x in it if x not in (IT, '9.01')), sic=sic))


for nm in sorted(names):
    if not nm.startswith('CIK') or '-submissions-' in nm: continue
    j = json.loads(zf.read(nm)); cik = int(nm[3:13]); sic = str(j.get('sic') or ''); name = j.get('name') or ''
    take(cik, name, sic, j['filings']['recent'])
    for p in j['filings'].get('files', []):
        if p['name'] in names: take(cik, name, sic, json.loads(zf.read(p['name'])))
d = pd.DataFrame(rows).drop_duplicates('accession').reset_index(drop=True)
print('matched', len(d), flush=True)

# checkpoint (11-08: item701 lost 20h of header fetches to a final-write PermissionError): one line per fetched accession, resumed on restart
os.makedirs(R + '_stage/item_hist', exist_ok=True); CK = R + '_stage/item_hist/' + os.path.basename(O) + '.acc.tsv'
done = dict(l.rstrip('\n').split('\t') for l in open(CK) if '\t' in l) if os.path.exists(CK) else {}
print('checkpoint', len(done), flush=True); ck = open(CK, 'a')
acc = []
for r in d.itertuples():
    if r.accession in done: acc.append(done[r.accession] or None); continue
    u = f'https://www.sec.gov/Archives/edgar/data/{r.cik}/{r.accession}.txt'  # -index-headers.html 404s before ~2014; the .txt header always has it
    t0 = time.time(); a = None
    for k in range(4):
        try:
            x = S.get(u, timeout=30, stream=True); b = next(x.iter_content(8192), b'') if x.status_code == 200 else b''; x.close()
            if x.status_code == 200:
                m = re.search(rb'ACCEPTANCE-DATETIME>\s*(\d{14})', b); a = m.group(1).decode() if m else None; break
            if x.status_code == 404: break
        except requests.RequestException: pass
        time.sleep(2 * (k + 1))
    acc.append(a); ck.write(f'{r.accession}\t{a or ""}\n'); ck.flush(); time.sleep(max(0, GAP - (time.time() - t0)))
    if len(acc) % 5000 == 0: print('acceptance', len(acc), '/', len(d), flush=True)
ck.close()
d['acceptance'] = pd.to_datetime(pd.Series(acc), format='%Y%m%d%H%M%S').dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT').dt.tz_convert('UTC')
d['url'] = [f'https://www.sec.gov/Archives/edgar/data/{c}/{a.replace("-", "")}/{a}-index.htm' for c, a in zip(d.cik, d.accession)]

s = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'cik', 'market', 'type'])
s = s[(s.market == 'stocks') & s.cik.notna() & s.type.isin(['CS', 'ADRC'])].copy()
s['cik'] = s.cik.astype(str).str.lstrip('0').astype(int); s['snap'] = pd.to_datetime(s.snap)
s = s.groupby(['snap', 'cik']).ticker.agg(lambda x: ','.join(sorted(set(x)))).reset_index().sort_values('snap')
d['fd'] = pd.to_datetime(d.filed_date); d = d.sort_values('fd')
d = pd.merge_asof(d, s.rename(columns={'snap': 'fd'}), on='fd', by='cik', direction='backward', tolerance=pd.Timedelta(days=62))
d['tickers'] = d.ticker.fillna('')
d['available_at'] = edgar_release(d.acceptance, d.filed_date); check_release(d, 'available_at', 'acceptance', O)   # EDGAR release, not acceptance (navigator a3d5a408)
d = d[['accession', 'form', 'cik', 'company', 'tickers', 'acceptance', 'filed_date', 'items', 'other_items', 'sic', 'url', 'available_at']]
d = d.sort_values('acceptance').reset_index(drop=True)
d.to_parquet(O + '.part', index=False); os.replace(O + '.part', O)
print('item_hist', IT, len(d), 'no_acceptance', d.acceptance.isna().sum(), 'with_ticker', (d.tickers != '').sum(),
      'by_year', pd.to_datetime(d.filed_date).dt.year.value_counts().sort_index().to_dict())
