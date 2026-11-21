# 42 Macro signals (Dan's subscription) -> refdata parquet, incremental. Creds read in place from the dan project's .gate (never copied/printed).
# Tables: historical_signals(date,ticker,drmo,vams,price), historical_regimes(date,regime), historical_kiss(date,data jsonb), tickers.
import json,os,urllib.request,pandas as pd
GATE='/mnt/nas/data/code/tradedesk/projects/dan/.gate/42macro.env'
REF=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/'
CLIENT='2jkutupa0vhqnmssddhvsnvavn'
def post(u,b,h):
    return json.loads(urllib.request.urlopen(urllib.request.Request(u,json.dumps(b).encode(),h),timeout=180).read().decode())
env=dict(l.strip().split('=',1) for l in open(GATE) if '=' in l)
tok=post('https://cognito-idp.us-east-2.amazonaws.com/',{'AuthFlow':'USER_PASSWORD_AUTH','ClientId':CLIENT,'AuthParameters':{'USERNAME':env['MACRO42_USER'],'PASSWORD':env['MACRO42_PASS']}},
 {'Content-Type':'application/x-amz-json-1.1','X-Amz-Target':'AWSCognitoIdentityProviderService.InitiateAuth'})['AuthenticationResult']['IdToken']
def gql(q):
    r=post('https://signals-graphql.42macro.com/v1/graphql',{'query':q},{'content-type':'application/json','authorization':'Bearer '+tok});assert 'errors' not in r,str(r['errors'])[:200];return r['data']
def pull(tbl,fields,since,order='date',page=20000):
    rows=[];off=0;w=f'where:{{date:{{_gt:"{since}"}}}},' if since else ''
    ob='order_by:[{date:asc},{ticker:asc}]' if 'ticker' in fields else 'order_by:{date:asc}'
    while True:
        r=gql(f'{{{tbl}({w}{ob},limit:{page},offset:{off}){{{fields}}}}}')[tbl]
        rows+=r;off+=len(r)
        if len(r)<page: break
    return rows
def upd(name,fields,tbl,key,flat=None):
    p=REF+name+'.parquet';old=pd.read_parquet(p) if os.path.exists(p) else None
    since=None if old is None else (old.date.max()[:10])
    # re-pull from the last stored date (inclusive) to catch partial days and revisions
    rows=pull(tbl,fields,None if since is None else (pd.Timestamp(since)-pd.Timedelta(days=1)).strftime('%Y-%m-%d'))
    n=pd.DataFrame(flat(rows) if flat else rows)
    if not len(n): print(name,'no rows');return
    n['date']=n.date.astype(str).str[:10]
    o=n if old is None else pd.concat([old[~old.date.isin(set(n.date))],n])
    o=o[o.date>'1970-01-01']   # 11-21: upstream serves 2 epoch-placeholder rows (CVIX, XBT dated 1970-01-01 = null date); not observations
    o=o.sort_values(key).reset_index(drop=True);o.to_parquet(p+'.tmp',index=False);os.replace(p+'.tmp',p);print(name,len(o),o.date.min(),o.date.max())
upd('macro42_signals_daily','date ticker drmo vams price','historical_signals',['date','ticker'])
upd('macro42_regimes','date regime','historical_regimes',['date'])
def kflat(rows): return [{'date':r['date'],'ticker':x['ticker'],'percent':x['percent'],'delta':x.get('delta')} for r in rows for x in r['data']]
upd('macro42_kiss_weights','date data','historical_kiss',['date','ticker'],kflat)
t=gql('{tickers{ticker name category}}')['tickers'];pd.DataFrame(t).to_parquet(REF+'macro42_tickers.parquet',index=False);print('tickers',len(t))
