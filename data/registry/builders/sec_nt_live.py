"""sec_nt_live: intraday NT 10-K / NT 10-Q (+/A, NT 10-KT/QT) capture from EDGAR's live "getcurrent" Atom feed -> refdata/sec_nt_live_v1.parquet (append-only).
Cron every 5 min, Mon-Fri 06:00-22:00 ET (EDGAR's acceptance window). Pages the feed (100/page, up to 5) until it reaches an
accession already captured. One data.sec.gov submissions lookup per NEW cik (sic, tickers; cached in .cache/sec_cik_sic.json).
Cols: accession, form (NT 10-K, NT 10-Q, NT 10-K/A, ...), cik, company, acceptance (UTC; the feed's <updated>), filed_date, items/item_text (empty for NT), sic, tickers, url, captured_at (UTC poll time), available_at (= captured_at; what a live reader could have seen).
SEC fair-access: UA with contact, <10 req/s."""
import os,re,json,html,time,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/';O=R+'data/refdata/sec_nt_live_v1.parquet';C=R+'.cache/sec_cik_sic.json'   # shared with sec_8k_live
H={'User-Agent':'Ben Sack ben@sack.io'}
F='https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=NT%2010&company=&dateb=&owner=include&start={}&count=100&output=atom'
old=pd.read_parquet(O) if os.path.exists(O) else None;have=set(old.accession) if old is not None else set()
now=pd.Timestamp.now(tz='UTC');rows=[]
for p in range(5):
    t=requests.get(F.format(p*100),headers=H,timeout=30).text;time.sleep(1.0)  # SEC 10 req/s per IP shared with mind (11-16)
    es=re.findall(r'<entry>(.*?)</entry>',t,re.S);seen=False
    for e in es:
        acc=re.search(r'accession-number=([\d-]+)',e).group(1)
        if acc in have:seen=True;continue
        ti=re.search(r'<title>(.*?) - (.*) \((\d{10})\) \(',e);s=html.unescape(re.search(r'<summary[^>]*>(.*?)</summary>',e,re.S).group(1))
        it=re.findall(r'Item (\d+\.\d+): ([^<\n]*)',s)
        rows.append(dict(accession=acc,form=ti.group(1),cik=int(ti.group(3)),company=html.unescape(ti.group(2)),
            acceptance=pd.Timestamp(re.search(r'<updated>(.*?)</updated>',e).group(1)[:19]).tz_localize('America/New_York').tz_convert('UTC'),
            filed_date=re.search(r'Filed:</b> (\S+)',s).group(1),items=';'.join(a for a,_ in it),item_text=' | '.join(b.strip() for _,b in it),
            url=re.search(r'href="([^"]+)"',e).group(1)));have.add(acc)
    if seen or len(es)<100:break
if not rows:raise SystemExit
cache=json.load(open(C)) if os.path.exists(C) else {}
blank=set(old.cik[old.sic=='']) if old is not None else set()
for c in ({r['cik'] for r in rows}|blank)-{int(k) for k in cache}:
    try:j=requests.get(f'https://data.sec.gov/submissions/CIK{c:010d}.json',headers=H,timeout=30).json();cache[str(c)]=[j.get('sic') or '',','.join(j.get('tickers') or [])]
    except Exception as x:print('sic lookup failed',c,x)   # left uncached: retried next run (row keeps sic '')
    time.sleep(0.25)
json.dump(cache,open(C+'.tmp','w'));os.replace(C+'.tmp',C)
n=pd.DataFrame(rows);n['sic']=n.cik.map(lambda c:cache.get(str(c),['',''])[0]);n['tickers']=n.cik.map(lambda c:cache.get(str(c),['',''])[1])
n['captured_at']=now;n['available_at']=now
n=pd.concat([old,n],ignore_index=True) if old is not None else n
b=n.sic=='';n.loc[b,'sic']=n.cik[b].map(lambda c:cache.get(str(c),['',''])[0]);n.loc[b,'tickers']=n.cik[b].map(lambda c:cache.get(str(c),['',''])[1])   # backfill rows whose lookup failed earlier
n.sort_values('acceptance').to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print(now.strftime('%H:%MZ'),'new',len(rows))
