#!/usr/bin/env python3
"""Forward recorders (history only exists from first capture) via apis:
 deribit-options-chain -> refdata/deribit_options_snapshots/date=YYYY-MM-DD.parquet (BTC+ETH options, hourly) and refdata/deribit_futures_snapshots.parquet (dated futures+perpetuals incl. funding, hourly).
 defillama-defi-data  -> refdata/defillama_{protocols_top500,chains,stablecoins}_vintages.parquet (every 6h, appended on change).
available_at: Deribit = the instrument's exchange `time` (UTC, exact); DefiLlama = capture time (INFERRED, payload has no timestamp).
Modes: deribit | defillama | daily (both once, then ensures detached loop; pidfile /tmp/crypto_deribit_defillama.pid) | loop."""
import sys,os,re,json,time,subprocess,pandas as pd,_apis_util as u
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata');PID='/tmp/crypto_deribit_defillama.pid'
OC=['instrument','currency','type','expiry','daysToExpiry','strike','underlyingPrice','markPrice','bidPrice','askPrice','lastPrice','markPriceUsd','bidPriceUsd','askPriceUsd','markIv','openInterest','volume24h','volumeUsd24h','estimatedDeliveryPrice','time']
def flat(items):
    df=pd.DataFrame(items)
    for c in df.columns:
        if df[c].map(lambda x:isinstance(x,(list,dict))).any():df[c]=df[c].map(lambda x:json.dumps(x,sort_keys=True) if isinstance(x,(list,dict)) else x)
    for c in df.columns:
        if df[c].dtype==object:df[c]=df[c].map(lambda x:x if x is None or x!=x else str(x))
    return df
def deribit():
    fut=u.call('deribit-options-chain',{'currencies':['BTC','ETH'],'kind':'future','maxItems':500},tries=2)
    if fut is None:return 'deribit fail'
    ff=flat(fut['items']);ff['available_at']=pd.to_datetime(ff['time'],utc=True,format='ISO8601')
    nf=u.merge(R+'/deribit_futures_snapshots.parquet',ff,False)
    rows=[];miss=0
    for cur in('BTC','ETH'):
        codes=sorted({i['instrument'].split('-')[1] for i in fut['items'] if i['currency']==cur and i['instrument'].split('-')[1]!='PERPETUAL'})
        r0=u.call('deribit-options-chain',{'currencies':[cur],'maxItems':500},tries=2)
        if r0:codes=sorted(set(codes)|{i['instrument'].split('-')[1] for i in r0['items']})
        for c in codes:
            for ot in('call','put'):
                r=u.call('deribit-options-chain',{'currencies':[cur],'expiries':c,'optionType':ot,'maxItems':500},tries=2)
                if r is None:miss+=1;continue
                if r['truncated']:miss+=1
                rows+=r['items']
    if not rows:return 'deribit options empty'
    d=pd.DataFrame(rows)[OC].drop_duplicates('instrument');d['available_at']=pd.to_datetime(d['time'],utc=True,format='ISO8601')
    os.makedirs(R+'/deribit_options_snapshots',exist_ok=True)
    day=pd.Timestamp.now(tz='UTC').strftime('%Y-%m-%d');p=f'{R}/deribit_options_snapshots/date={day}.parquet'
    d['snapshot_at']=pd.Timestamp.now(tz='UTC').floor('s')
    if os.path.exists(p):d=pd.concat([pd.read_parquet(p),d],ignore_index=True)
    d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    return f'deribit options {len(rows)} calls_missing_or_truncated={miss} day_rows={len(d)} futures_total={nf}'
def defillama():
    out=[]
    for ds,name,mx in(('protocols','protocols_top500',500),('chains','chains',500),('stablecoins','stablecoins',500)):
        r=u.call('defillama-defi-data',{'dataset':ds,'maxItems':mx},tries=2)
        if r is None or not r['items']:out.append(ds+' fail');continue
        df=flat(r['items']);
        if ds=='protocols':df=df.drop(columns=[c for c in('description','twitter','url') if c in df.columns])
        if 'chainId' in df.columns:df['chainId']=df['chainId'].map(lambda x:None if x is None or x!=x else str(int(x)) if isinstance(x,float) and x.is_integer() else str(x))   # stored as text; an all-number reply came back as floats (12-19)
        df['available_at']=pd.Timestamp.now(tz='UTC').floor('s');out.append(f"{ds} {len(df)} total={u.merge(R+f'/defillama_{name}_vintages.parquet',df,False)}")
    return ' | '.join(out)
def krw():
    rows=[]
    for slug,b,sy in(('upbit-market-data',{'symbols':'KRW-BTC,KRW-ETH,KRW-XRP,KRW-SOL,KRW-USDT','maxItems':20},'symbol'),('bithumb-market-data',{'symbols':'BTC,ETH,XRP,SOL,USDT','quote':'KRW','maxItems':20},'symbol'),('binance-market-data',{'mode':'tickers','symbols':'BTCUSDT,ETHUSDT,XRPUSDT,SOLUSDT','maxItems':10},'symbol'),('coinbase-exchange-prices',{'products':'BTC-USD,ETH-USD,XRP-USD,SOL-USD','maxItems':10},'product')):
        r=u.call(slug,b,tries=2)
        for i in (r or {'items':[]})['items']:
            rows.append(dict(venue=slug.split('-')[0],symbol=i.get(sy),last=i.get('last',i.get('lastPrice',i.get('price'))),bid=i.get('bid'),ask=i.get('ask'),volume24h=i.get('volume24h',i.get('volume')),venue_time=str(i.get('time',i.get('closeTime')))))
    if not rows:return 'krw fail'
    df=pd.DataFrame(rows);df['available_at']=pd.Timestamp.now(tz='UTC').floor('s');df['snapshot_at']=df['available_at']
    p=R+'/kr_crypto_premium_snapshots.parquet'
    if os.path.exists(p):df=pd.concat([pd.read_parquet(p),df],ignore_index=True)
    df.to_parquet(p+'.part',index=False);os.replace(p+'.part',p);return f'krw rows {len(df)}'
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
if mode=='loop':
    open(PID,'w').write(str(os.getpid()));n=0
    while True:
        t=time.time()
        try:deribit()
        except Exception:pass
        try:krw()
        except Exception:pass
        if n%6==0:
            try:defillama()
            except Exception:pass
        n+=1;time.sleep(max(60,3600-(time.time()-t)))
if mode in('deribit','daily'):print(deribit())
if mode in('defillama','daily'):print(defillama())
if mode in('krw','daily'):print(krw())
if mode=='daily':
    try:
        pid=int(open(PID).read());ok='crypto_deribit_defillama.py' in open(f'/proc/{pid}/cmdline').read()
    except Exception:ok=False
    if not ok:subprocess.Popen(['nice','-n','19',sys.executable,os.path.abspath(__file__),'loop'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
