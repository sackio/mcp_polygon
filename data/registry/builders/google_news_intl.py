"""Google News per country/language headlines via apis google-news -> refdata/google_news_intl.parquet. ACCRUAL ONLY (no replayable history).
One row per (country, googleNewsUrl), first sight: captured_at = UTC time WE first saw it (the point-in-time stamp); published_at = Google's publish time; rank_first/query_first = first-seen position. Append-only, never rewritten.
Feeds: topics business + world + top stories per country. Usage: google_news_intl.py"""
import os,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/google_news_intl.parquet'
C=[('US','en'),('GB','en'),('DE','de'),('FR','fr'),('IT','it'),('ES','es'),('NL','nl'),('CH','de'),('SE','sv'),('JP','ja'),('KR','ko'),('CN','zh-CN'),('HK','zh-HK'),('TW','zh-TW'),('IN','en'),('SG','en'),('AU','en'),('CA','en'),('BR','pt-419'),('MX','es-419'),('ZA','en'),('TR','tr'),('PL','pl'),('SA','ar'),('ID','id'),('TH','th'),('MY','en'),('PH','en'),('VN','vi'),('IL','he'),('AR','es-419'),('CL','es-419'),('CO','es-419'),('NO','no'),('DK','da'),('FI','fi'),('AT','de'),('BE','fr'),('IE','en'),('NZ','en')]
rows=[];bad=[]
for c,l in C:
    r=u.call('google-news',{'topics':['business','world'],'topStories':True,'country':c,'language':l,'maxItems':500},tries=3)
    if r is None:bad.append(c);continue
    rows+=r['items']
n=pd.DataFrame(rows)
if not n.empty:
    n=n.drop_duplicates(['country','googleNewsUrl']).rename(columns={'publishedAt':'published_at','sourceUrl':'source_url','googleNewsUrl':'url','rank':'rank_first','query':'query_first','type':'type_first'})
    n['captured_at']=pd.Timestamp.now(tz='UTC')
    n=n[['country','language','source','source_url','title','published_at','url','rank_first','query_first','type_first','captured_at']]
    if os.path.exists(R):
        o=pd.read_parquet(R);k=set(zip(o.country,o.url));n=n[[(a,b) not in k for a,b in zip(n.country,n.url)]]
        n=pd.concat([o,n],ignore_index=True)
    n.to_parquet(R+'.part',index=False);os.replace(R+'.part',R)
    print('rows',len(n),'fetched',len(rows),'bad',bad)
