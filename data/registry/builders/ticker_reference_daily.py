# Daily US ticker reference (Massive /v3/reference/tickers, active, stocks): ticker,name,market,locale,primary_exchange,type,active,cik,composite_figi,last_updated_utc,fetched_at. Atomic replace; refuses to shrink >5%.
import requests,pandas as pd,os,re,datetime as D
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','..')
key=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'/.env') if l.startswith('POLYGON_API_KEY=')][0]
H={'Authorization':'Bearer '+key};rows=[];url='https://api.massive.com/v3/reference/tickers';p={'market':'stocks','active':'true','limit':1000}
while url:
    r=requests.get(url,params=p,headers=H,timeout=60);r.raise_for_status();j=r.json();rows+=j.get('results',[])
    url=j.get('next_url');p={}
d=pd.DataFrame(rows);keep=[c for c in ['ticker','name','market','locale','primary_exchange','type','active','cik','composite_figi','last_updated_utc'] if c in d]
d=d[keep];d['fetched_at']=D.datetime.now(D.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
P=R+'/data/refdata/ticker_reference_us.parquet'
if os.path.exists(P): assert len(d)>=0.95*len(pd.read_parquet(P)),'shrunk'
d.to_parquet(P+'.tmp',index=False);os.replace(P+'.tmp',P);print('ticker_reference_us',len(d),d.type.value_counts().head(4).to_dict())
