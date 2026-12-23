#!/usr/bin/env python3
"""sec_8k_item101: every 8-K / 8-K/A carrying Item 1.01 (Entry into a Material Definitive Agreement) with its item text -> refdata/sec_8k_item101_v1.parquet.
Built for the policy desk (thread-tradedesk-10, via tradedesk 11-07). Index: refdata/sec_filing_events_v2.parquet (EDGAR, acceptance UTC, 2022-01-03+).
Text: Massive /stocks/filings/8-K/vX/text, pulled per filing_date (paged, limit 1000), joined on accession; only 1.01 accessions kept.
available_at = when a live reader can have the filing (_apis_util.edgar_release: acceptance + 5 min; 06:10 ET on the filing date if EDGAR held it overnight; navigator a3d5a408 2026-12-23). items_text is Massive's parse of the filing's item sections (all items, not only 1.01);
empty when Massive has no text for that accession. Cols: accession, form, cik, company, tickers, acceptance, filed_date, items, items_text, url, available_at.
Usage: sec_8k_item101.py [--workers 6] [--full]   (default incremental: re-fetch text only for filing days >= newest-5d, reuse older text; key POLYGON_API_KEY from repo .env, never printed)"""
import os,re,sys,time,requests,concurrent.futures as cf,pandas as pd;sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import edgar_release,check_release
G='/mnt/nas/data/code/forks/mcp_polygon/';R=G+'data/refdata/';O=R+'sec_8k_item101_v1.parquet'
K=re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)',open(G+'.env').read(),re.M).group(1)
W=int(sys.argv[sys.argv.index('--workers')+1]) if '--workers' in sys.argv else 6
s=pd.read_parquet(R+'sec_filing_events_v2.parquet',columns=['form','filedDate','acceptanceDateTime','company','tickers','cik','items','accession','url'])
s=s[s.form.isin(['8-K','8-K/A'])&s['items'].astype(str).str.contains(r'(?:^|;)1\.01(?:;|$)')].drop_duplicates('accession')
want=set(s.accession);days=sorted(s.filedDate.dt.strftime('%Y-%m-%d').unique())
prev={}
if os.path.exists(O) and '--full' not in sys.argv:
    o=pd.read_parquet(O,columns=['accession','filed_date','items_text']);lo=(pd.Timestamp(o.filed_date.max())-pd.Timedelta(days=5)).strftime('%Y-%m-%d')
    prev=dict(zip(o.accession[o.filed_date<lo],o.items_text[o.filed_date<lo]));days=[x for x in days if x>=lo]
print('index',len(s),'days to fetch',len(days),'reused text',len(prev),flush=True)
def day(d):
    out={};url='https://api.massive.com/stocks/filings/8-K/vX/text';p={'filing_date':d,'limit':1000,'apiKey':K};n=0
    while url:
        for k in range(6):
            try:
                r=requests.get(url,params=p,timeout=120)
                if r.status_code==429 or r.status_code>=500:time.sleep(2**k);continue
                r.raise_for_status();j=r.json();break
            except requests.RequestException:time.sleep(2**k)
        else:return d,out,'FAIL'
        for x in j.get('results') or []:
            a=x.get('accession_number')
            if a in want:out[a]=x.get('items_text') or ''
        n+=1;url=j.get('next_url');p={'apiKey':K}
    return d,out,n
txt=dict(prev);bad=[]
with cf.ThreadPoolExecutor(W) as ex:
    for i,(d,o,n) in enumerate(ex.map(day,days)):
        txt.update(o)
        if n=='FAIL':bad.append(d)
        if i%100==0:print(i,d,len(txt),flush=True)
s['items_text']=s.accession.map(txt).fillna('')
d=pd.DataFrame({'accession':s.accession,'form':s.form,'cik':pd.to_numeric(s.cik,errors='coerce').astype('Int64'),'company':s.company,'tickers':s.tickers.fillna(''),
    'acceptance':s.acceptanceDateTime,'filed_date':s.filedDate.dt.date.astype(str),'items':s['items'],'items_text':s.items_text,'url':s.url})
d['available_at']=edgar_release(d.acceptance,d.filed_date);check_release(d,'available_at','acceptance','sec_8k_item101');d=d.sort_values('acceptance').reset_index(drop=True)
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
cov=(d.items_text.str.len()>0).mean()
print('item101',len(d),d.acceptance.min(),d.acceptance.max(),'text coverage',round(cov,4),'failed days',len(bad),bad[:10])
print('coverage by year',d.assign(y=d.filed_date.str[:4],t=d.items_text.str.len()>0).groupby('y').t.mean().round(3).to_dict())
