# One-off: backfill binance BTC/ETH funding into refdata/crypto_perp_funding_history.parquet (+ v2 view) from the
# public archive data.binance.vision (monthly fundingRate zips; fapi itself returns 451 from here). Archive starts 2020-01:
# 2019-09..12 (listing to archive start) is NOT available by this route. Rows only before the existing first binance row.
# markPrice is not in the archive (NaN). available_at = fundingTime (calc_time); backfill=True. Usage: python3 this.py
import io,os,sys,zipfile,requests,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/';H=R+'crypto_perp_funding_history.parquet'
U='https://data.binance.vision/data/futures/um/monthly/fundingRate/{s}/{s}-fundingRate-{m}.zip'
old=pd.read_parquet(H);now=pd.Timestamp.now(tz='UTC');add=[]
for b in ('BTC','ETH'):
    cut=old[(old.exchange=='binance')&(old.base==b)].fundingTime.min()
    for m in pd.period_range('2019-09',cut.strftime('%Y-%m'),freq='M'):
        r=requests.get(U.format(s=b+'USDT',m=m),timeout=60)
        if r.status_code==404:print('missing',b,m);continue
        r.raise_for_status()
        x=pd.read_csv(zipfile.ZipFile(io.BytesIO(r.content)).open(f'{b}USDT-fundingRate-{m}.csv'))
        x=pd.DataFrame({'exchange':'binance','base':b,'fundingTime':pd.to_datetime(x.calc_time,unit='ms',utc=True),
            'fundingRate':x.last_funding_rate.astype(float),'fundingIntervalHours':x.funding_interval_hours.astype('int64')})
        add.append(x[x.fundingTime<cut])
h=pd.concat(add,ignore_index=True).drop_duplicates(['exchange','base','fundingTime'])
h['annualizedPct']=h.fundingRate*100*365*24/h.fundingIntervalHours;h['markPrice']=float('nan')
h['available_at']=h.fundingTime;h['captured_at']=now;h['backfill']=True
k=set(zip(old.exchange,old.base,old.fundingTime));h=h[[t not in k for t in zip(h.exchange,h.base,h.fundingTime)]]
print(h.groupby('base').fundingTime.agg(['min','max','count']).to_string())
if '--dry' in sys.argv:sys.exit()
n=pd.concat([old,h[old.columns]],ignore_index=True).sort_values(['exchange','base','fundingTime']).reset_index(drop=True)
n.to_parquet(H+'.tmp',index=False);os.replace(H+'.tmp',H)
n['available_at_safe']=pd.to_datetime(n.fundingTime,utc=True)+pd.Timedelta(minutes=5)
n.to_parquet(R+'crypto_perp_funding_history_v2.parquet.part',index=False);os.replace(R+'crypto_perp_funding_history_v2.parquet.part',R+'crypto_perp_funding_history_v2.parquet')
print('written',len(n))
