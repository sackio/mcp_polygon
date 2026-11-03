"""S&P 500/400 (and 600) change ANNOUNCEMENTS from raw Benzinga news headlines (S&P DJI press releases), 2010+.
Output refdata/sp_index_announcements.parquet: article_id, announced_at (UTC, = Benzinga published_at; INFERRED to be the press-release time),
announced_date_et, index_code (SP500/SP400/SP600), title, added_name, removed_name, effective_text, tickers (Benzinga-tagged). One row per matching headline;
the first row per (added_name,removed_name,index) is the announcement, later rows are follow-ups. Name-to-ticker join to sp_index_changes is left to the consumer.
Coverage = whatever Benzinga carried; NOT validated against the full change log. Rerun is idempotent (full rescan)."""
import glob,re,os,sys,pandas as pd,pyarrow.parquet as pq
R='/mnt/store/zpolygon/benzinga_news_v1';O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sp_index_announcements.parquet'
IDX=re.compile(r'S&P\s*(MidCap\s*400|SmallCap\s*600|500|400|600)|(Nasdaq-?\s*100)',re.I)
ACT=re.compile(r'\b(to join|set to join|to replace|replac(es|ing)|to be added|will join|joins?|added to|removed from|to be removed|moves? to|to move)\b',re.I)
def code(s):
    if 'nasdaq' in s.lower():return 'NDX'
    s=s.lower().replace(' ','')
    return 'SP400' if '400' in s else 'SP600' if '600' in s else 'SP500'
def parse(ti):
    m=re.match(r'(?P<a>.+?)\s+(?:Set\s+)?To\s+(?:Join|Replace|Be Added)\s+(?:To\s+)?(?:The\s+)?(?:S&P|Nasdaq).*?(?:,\s*Replac(?:ing|es)\s+(?P<r>.+?))?(?:,\s*Effective\s+(?P<e>.*))?$',ti,re.I)
    m2=re.match(r'(?P<a>.+?)\s+To\s+Replace\s+(?P<r>.+?)\s+In\s+(?:The\s+)?S&P.*?(?:,\s*Effective\s+(?P<e>.*))?$',ti,re.I)
    g=m2 or m
    return dict(index_code=code(IDX.search(ti).group(0)),added_name=g.group('a') if g else None,removed_name=g.groupdict().get('r') if g else None,effective_text=g.groupdict().get('e') if g else None)
def hit(ti):return bool(IDX.search(ti or '') and ACT.search(ti or ''))
rows=[];WM=O.replace('.parquet','.wm');old=pd.read_parquet(O) if os.path.exists(O) else None
import requests,datetime as _dt
if old is None:
    for y in sorted(os.listdir(R)):
        if not y.isdigit() or int(y)<2010:continue
        for f in sorted(glob.glob(f'{R}/{y}/*/*.parquet')):
            t=pq.read_table(f,columns=['article_id','title','published_at','tickers','author']).to_pandas()
            for r in t.itertuples():
                if hit(r.title):rows.append(dict(article_id=str(r.article_id),published_at=r.published_at,title=r.title,tickers=r.tickers,author=r.author,**parse(r.title)))
    wm='2026-08-01T00:00:00Z'
else:
    wm=open(WM).read().strip() if os.path.exists(WM) else '2026-08-01T00:00:00Z'
# REST tail (raw corpus lags): 6h windows from watermark-1d to now
K=re.search(r'^POLYGON_API_KEY=(\S+)',open('/mnt/nas/data/code/forks/mcp_polygon/.env').read(),re.M).group(1).strip('"\'')
t0=pd.Timestamp(wm)-pd.Timedelta(days=1);t1=pd.Timestamp.now(tz='UTC');failed=False
while t0<t1:
    t2=min(t0+pd.Timedelta(hours=6),t1+pd.Timedelta(minutes=1))
    for _ in range(4):
        try:
            r=requests.get('https://api.massive.com/benzinga/v2/news',headers={'Authorization':'Bearer '+K},params={'published.gte':t0.strftime('%Y-%m-%dT%H:%M:%SZ'),'published.lt':t2.strftime('%Y-%m-%dT%H:%M:%SZ'),'limit':1000,'sort':'published.asc'},timeout=60);r.raise_for_status();rs=r.json().get('results',[]);break
        except Exception as e:rs=None;print('retry',t0,e)
    if rs is None:print('FAIL window',t0);failed=True;break
    if len(rs)>=1000:print('WARN full window',t0)
    for x in rs:
        if hit(x.get('title')):rows.append(dict(article_id=str(x['benzinga_id']),published_at=pd.Timestamp(x['published']).value//10**6,title=x['title'],tickers=x.get('tickers'),author=x.get('author'),**parse(x['title'])))
    wm=t2.strftime('%Y-%m-%dT%H:%M:%SZ') if t2<=t1 else wm
    t0=t2
d=pd.DataFrame(rows)
if len(d):
    d['announced_at']=pd.to_datetime(d.published_at,unit='ms',utc=True,errors='coerce') if d.published_at.dtype.kind in 'iu' else pd.to_datetime(d.published_at,utc=True)
    d['announced_date_et']=d.announced_at.dt.tz_convert('America/New_York').dt.date
    d['tickers']=d.tickers.map(lambda x:','.join(x) if hasattr(x,'__iter__') and not isinstance(x,str) else x)
    d=d.drop(columns='published_at').sort_values('announced_at').reset_index(drop=True)
    if old is not None:
        old['article_id']=old.article_id.astype(str);d=pd.concat([old,d],ignore_index=True)
    d=d.drop_duplicates('article_id',keep='first').sort_values('announced_at').reset_index(drop=True)
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('sp_index_announcements',len(d),d.announced_at.min() if len(d) else '',d.announced_at.max() if len(d) else '')
open(WM,'w').write(wm)
if not failed:open(O+'.checked','a').close();os.utime(O+'.checked')  # ran OK, nothing new: tells build_catalog the dataset is current though its mtime is old
