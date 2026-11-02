"""Alpaca-VENUE crypto daily bars (not Massive/global) -> refdata/alpaca_crypto_daily.parquet. Public endpoint data.alpaca.markets/v1beta3/crypto/us/bars (no key needed), 1Day, 2024-10-01+, every USD pair Alpaca serves from the list below.
Cols: date (UTC day), symbol, open, high, low, close, volume (base units), vwap, trade_count, dollar_volume (= close*volume, the live advol rule's definition), available_at (= day end UTC, INFERRED), captured_at. Only COMPLETED UTC days. Full rebuild each run, atomic replace; values of past days can move slightly if Alpaca restates late prints.
VENUE volume ~7,000x smaller than Massive/global crypto volume: not interchangeable (silent substitution). Usage: alpaca_crypto_daily.py"""
import requests,pandas as pd,time
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/alpaca_crypto_daily.parquet'
S=['AAVE','AVAX','BAT','BCH','BTC','CRV','DOGE','DOT','ETH','GRT','LINK','LTC','MKR','PEPE','SHIB','SKY','SOL','SUSHI','TRUMP','UNI','XRP','XTZ','YFI','USDT','USDC','HYPE','BONK','WIF','ADA','NEAR','ARB','OP','APE','FIL','ATOM','ONDO','RENDER','TAO','XLM','ETC']
syms=','.join(s+'/USD' for s in S);rows=[];tok=None
while True:
    p={'symbols':syms,'timeframe':'1Day','start':'2024-10-01','limit':10000}
    if tok:p['page_token']=tok
    for i in range(4):
        r=requests.get('https://data.alpaca.markets/v1beta3/crypto/us/bars',params=p,timeout=60)
        if r.status_code==200:break
        time.sleep(5*(i+1))
    else:print('FAIL',r.status_code,r.text[:100]);raise SystemExit(1)
    j=r.json()
    for s,b in j['bars'].items():
        for x in b:rows.append(dict(symbol=s,date=x['t'][:10],open=x['o'],high=x['h'],low=x['l'],close=x['c'],volume=x['v'],vwap=x['vw'],trade_count=x['n']))
    tok=j.get('next_page_token')
    if not tok:break
d=pd.DataFrame(rows);d['date']=pd.to_datetime(d.date)
d=d[d.date<pd.Timestamp.now(tz='UTC').tz_localize(None).normalize()]
d['dollar_volume']=d.close*d.volume;d['available_at']=(d.date+pd.Timedelta(days=1)).dt.tz_localize('UTC');d['captured_at']=pd.Timestamp.now(tz='UTC')
d=d.sort_values(['symbol','date']).reset_index(drop=True);d.to_parquet(P+'.part',index=False)
import os;os.replace(P+'.part',P)
print('rows',len(d),'symbols',d.symbol.nunique(),d.date.min().date(),d.date.max().date())
print(d.groupby('symbol').date.agg(['min','count']).to_string())
