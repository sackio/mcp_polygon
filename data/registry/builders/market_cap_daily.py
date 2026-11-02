"""Nightly market cap per US CS/ADRC ticker from REST /v3/reference/tickers/{T}.
Appends rows (asof_date=run date UTC, ticker, market_cap, weighted_shares, share_class_shares) to
refdata/market_cap_daily.parquet; same-day rerun replaces that day. Bearer auth; key from repo .env."""
import os,sys,datetime as dt,requests,pandas as pd
from concurrent.futures import ThreadPoolExecutor
R=os.path.abspath(os.path.join(os.path.dirname(__file__),'..','..','..'))
K=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'/.env') if l.startswith(('MASSIVE_API_KEY=','POLYGON_API_KEY='))][0]
O=R+'/data/refdata/market_cap_daily.parquet'
ref=pd.read_parquet(R+'/data/refdata/ticker_reference_us.parquet')
T=sorted(ref[(ref.active==True)&ref.type.isin(['CS','ADRC'])].ticker.unique())
if len(sys.argv)>1:T=T[:int(sys.argv[1])]
s=requests.Session();s.headers['Authorization']='Bearer '+K
def f(t):
    for _ in range(3):
        try:
            r=s.get('https://api.massive.com/v3/reference/tickers/'+requests.utils.quote(t,safe=''),timeout=20)
            if r.status_code==200:
                x=r.json().get('results',{});return (t,x.get('market_cap'),x.get('weighted_shares_outstanding'),x.get('share_class_shares_outstanding'))
            if r.status_code==404:return (t,None,None,None)
        except Exception:pass
    return (t,None,None,None)
with ThreadPoolExecutor(8) as p:rows=list(p.map(f,T))
d=pd.DataFrame(rows,columns=['ticker','market_cap','weighted_shares','share_class_shares'])
d.insert(0,'asof_date',pd.Timestamp(dt.datetime.utcnow().date()))
ok=d.market_cap.notna().sum()
if len(sys.argv)==1 and ok<0.5*len(d):sys.exit(f'REJECT only {ok}/{len(d)} with market_cap')
if os.path.exists(O):
    o=pd.read_parquet(O);d=pd.concat([o[o.asof_date!=d.asof_date.iloc[0]],d],ignore_index=True)
if len(sys.argv)==1:
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print(f'tickers {len(T)} with_cap {ok} rows_total {len(d)}')
