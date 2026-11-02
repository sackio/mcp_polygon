# Full refetch of BTC issuance/price/MVRV from Coin Metrics community API -> refdata/btc_issuance_daily.parquet (atomic replace).
import requests,pandas as pd,os
u='https://community-api.coinmetrics.io/v4/timeseries/asset-metrics'
P=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata','btc_issuance_daily.parquet')
r=requests.get(u,params={'assets':'btc','metrics':'IssTotNtv,IssTotUSD,BlkCnt,PriceUSD,CapMVRVCur,CapMrktCurUSD,SplyCur','frequency':'1d','page_size':10000,'start_time':'2009-01-01'},timeout=120).json()
assert r.get('data') and not r.get('next_page_token'),str(r)[:200]
d=pd.DataFrame(r['data']);d['date']=d.time.str[:10]
o=pd.DataFrame({'date':d.date,'iss_ntv':d.IssTotNtv.astype(float),'iss_usd':d.IssTotUSD.astype(float),'blk_cnt':d.BlkCnt.astype(float),'price_usd':d.PriceUSD.astype(float),
 'mvrv':d.CapMVRVCur.astype(float),'cap_mrkt_usd':d.CapMrktCurUSD.astype(float),'supply_btc':d.SplyCur.astype(float)})
o['cap_real_usd_derived']=o.cap_mrkt_usd/o.mvrv
o['mvrv_z']=(o.cap_mrkt_usd-o.cap_real_usd_derived)/o.cap_mrkt_usd.expanding(min_periods=365).std()
old=pd.read_parquet(P) if os.path.exists(P) else None
assert old is None or len(o)>=len(old)-1,'shorter than existing; refusing'
o.to_parquet(P+'.tmp',index=False);os.replace(P+'.tmp',P);print('btc_issuance',o.date.max(),len(o))
