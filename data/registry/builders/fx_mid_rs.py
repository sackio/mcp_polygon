import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pandas as pd,sys
d=sys.argv[1];f=f'/tmp/fxq/out/{d}.csv'
try: x=pd.read_csv(f,names=['ticker','ask_exchange','ask_price','bid_exchange','bid_price','ts'],usecols=['ticker','ask_price','bid_price','ts'])
except Exception: x=pd.DataFrame()
if x.empty: pd.DataFrame(columns=['pair','ts','open','high','low','close','n','spread_mean']).to_parquet(f'/tmp/fxq/out/{d}.parquet');sys.exit(0)
x=x[(x.ask_price>0)&(x.bid_price>0)&(x.ask_price>=x.bid_price)]
x['mid']=(x.ask_price+x.bid_price)/2;x['sp']=x.ask_price-x.bid_price;x['t']=pd.to_datetime(x.ts,unit='ns',utc=True);x['pair']=x.ticker.str[2:5]+x.ticker.str[6:]
out=[]
for p,g in x.sort_values('t').groupby('pair'):
    r=g.set_index('t').resample('5min')
    o=pd.DataFrame({'open':r.mid.first(),'high':r.mid.max(),'low':r.mid.min(),'close':r.mid.last(),'n':r.mid.count(),'spread_mean':r.sp.mean()}).dropna(subset=['open']).reset_index().rename(columns={'t':'ts'});o.insert(0,'pair',p);out.append(o)
pd.concat(out).to_parquet(f'/tmp/fxq/out/{d}.parquet',index=False)
