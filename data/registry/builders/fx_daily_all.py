"""All-pairs-in-allowlist FX daily bars from Massive flatfiles global_forex/day_aggs_v1 (2009-09+) -> refdata/fx_daily_all.parquet (new; fx_daily_2009 left untouched).
Pairs kept: both legs in the allowlist (majors + EM: KRW TWD IDR THB BRL TRY ILS PHP CNY CNH VND PEN INR MXN ZAR PLN CLP COP SGD HKD MYR ...). ~1,200 tickers exist in the lane; this keeps the allowlist only.
Cols: pair (no 'C:'/dash, e.g. USDKRW), date (flatfile day, UTC label), OHLC, volume(=ticks), transactions, available_at = date+1d 12:00Z (INFERRED: file publication lag, not an exact stamp).
Incremental: reads existing max(date), pulls only newer files (backfill if absent). Usage: fx_daily_all.py"""
import re,io,gzip,os,datetime as D,boto3,pandas as pd
from botocore.config import Config
from concurrent.futures import ThreadPoolExecutor
env={}
for l in open('/mnt/nas/data/code/quantum-feed/.env'):
    m=re.match(r'(POLYGON_S3_\w+)=(.*)',l.strip())
    if m:env[m[1]]=m[2].strip('"\'')
s=boto3.client('s3',endpoint_url=env['POLYGON_S3_ENDPOINT'],aws_access_key_id=env['POLYGON_S3_ACCESS_KEY'],aws_secret_access_key=env['POLYGON_S3_SECRET_KEY'],config=Config(read_timeout=120,retries={'max_attempts':4},max_pool_connections=8))
B=env['POLYGON_S3_BUCKET'];R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fx_daily_all.parquet'
A=set('USD EUR GBP JPY CHF CAD AUD NZD SEK NOK DKK PLN CZK HUF RON TRY ILS ZAR MXN BRL CLP COP PEN ARS CNH CNY HKD SGD TWD KRW INR IDR THB PHP MYR VND SAR AED EGP NGN KES RUB XAU XAG'.split())
old=pd.read_parquet(R) if os.path.exists(R) else None
last=str(old.date.max()) if old is not None else '0000'
keys=[]
for pg in s.get_paginator('list_objects_v2').paginate(Bucket=B,Prefix='global_forex/day_aggs_v1/'):
    keys+=[x['Key'] for x in pg.get('Contents',[]) if re.search(r'(\d{4}-\d{2}-\d{2})\.csv\.gz$',x['Key']) and re.search(r'(\d{4}-\d{2}-\d{2})',x['Key'])[1]>last]
def get(k):
    for i in range(4):
        try:
            d=pd.read_csv(io.BytesIO(s.get_object(Bucket=B,Key=k)['Body'].read()),compression='gzip')
            d['date']=re.search(r'(\d{4}-\d{2}-\d{2})',k)[1];return d
        except Exception as e:err=e
    return ('ERR',k,str(err))
with ThreadPoolExecutor(6) as ex:res=list(ex.map(get,keys))
bad=[r for r in res if isinstance(r,tuple)];ok=[r for r in res if not isinstance(r,tuple)]
print('files',len(keys),'bad',len(bad),bad[:3])
if ok:
    d=pd.concat(ok);p=d.ticker.str.replace('C:','').str.split('-',expand=True)
    d=d[p[0].isin(A)&p[1].isin(A)].copy();d['pair']=d.ticker.str.replace('C:','').str.replace('-','')
    d['available_at']=pd.to_datetime(d.date)+pd.Timedelta(days=1,hours=12);d['available_at']=d.available_at.dt.tz_localize('UTC')
    d=d.rename(columns={'volume':'ticks'})[['pair','date','open','high','low','close','ticks','transactions','available_at']]
    d=pd.concat([old,d],ignore_index=True) if old is not None else d
    d=d.drop_duplicates(['pair','date']).sort_values(['pair','date'])
    d.to_parquet(R+'.part',index=False);os.replace(R+'.part',R)
    print('rows',len(d),'pairs',d.pair.nunique(),d.date.min(),d.date.max())
