#!/usr/bin/env python3
"""iv30_daily_panel: per (date, ticker) ATM-implied vol from OPRA day_aggs (last-trade closes) for the PIT top-100 by trailing-60d median
dollar volume (ranked on data through D-1). Needs options_day_top500 built. Output refdata/iv30_daily_panel.parquet.
Per expiry (dte>=5 calendar): ATM strike = strike nearest spot with BOTH call and put traded (v>0); BS IV (q=0, r=treasury ~ interpolated 1m/3m/1y by T) solved separately for call and put, averaged.
iv30 = sqrt(linear interpolation of total variance in T between the last expiry with dte<=30 and the first with dte>30), NaN if either side missing.
Non-adjusted roots only. Usage: iv30_daily_panel.py [YYYY ...]"""
import os,sys,numpy as np,pandas as pd,pyarrow.parquet as pq
from scipy.special import ndtr
from multiprocessing import Pool
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';O=D+'options_day_top500/'
def bs(S,K,T,r,sig,cp):
    sq=sig*np.sqrt(T);d1=(np.log(S/K)+(r+.5*sig**2)*T)/sq;d2=d1-sq;df=np.exp(-r*T)
    return np.where(cp==1,S*ndtr(d1)-K*df*ndtr(d2),K*df*ndtr(-d2)-S*ndtr(-d1))
def iv(price,S,K,T,r,cp):
    lo=np.full(len(price),1e-3);hi=np.full(len(price),8.0)
    intr=np.where(cp==1,np.maximum(S-K*np.exp(-r*T),0),np.maximum(K*np.exp(-r*T)-S,0))
    ok=(price>intr+1e-6)&(price<np.where(cp==1,S,K*np.exp(-r*T)))
    for _ in range(50):
        mid=(lo+hi)/2;p=bs(S,K,T,r,mid,cp);up=p>price;hi=np.where(up,mid,hi);lo=np.where(up,lo,mid)
    return np.where(ok,(lo+hi)/2,np.nan)
def rate(T,row):
    xs=np.array([1/12,.25,1.0]);ys=np.array([row['yield_1_month'],row['yield_3_month'],row['yield_1_year']],float)/100
    return np.interp(T,xs,np.where(np.isnan(ys),np.nanmean(ys) if not np.isnan(ys).all() else 0.0,ys))
G={}
def init(y,roots):
    o=pq.read_table(O+y+'.parquet',columns=['date','root','expiry','cp','strike','c','v','n'],filters=[('adj','==',False),('v','>',0),('root','in',sorted(roots))]).to_pandas(strings_to_categorical=True,self_destruct=True);o['root']=o.root.astype(str);o['cp']=o.cp.astype(str);G['o']=o;G['ix']=o.groupby('date').indices   # projected + pre-filtered: full table was ~8.5 GB + a copy (2026, 56.5M rows; 20.7 GB peak 11-12); root/cp back to str so isin/== semantics are unchanged
def one(a):
    dt,tops,spot,yl=a
    o=G['o'];ii=G['ix'].get(dt)
    if ii is None:return None
    x=o.iloc[ii];x=x[x.root.isin(tops)&(x.v>0)&((x.expiry-dt).dt.days>=5)]
    if x.empty:return None
    c=x[x.cp=='C'].set_index(['root','expiry','strike'])[['c','v','n']].rename(columns=lambda k:k+'_c')
    p=x[x.cp=='P'].set_index(['root','expiry','strike'])[['c','v','n']].rename(columns=lambda k:k+'_p')
    j=c.join(p,how='inner').reset_index()
    if j.empty:return None
    j['S']=j.root.map(spot);j=j.dropna(subset=['S'])
    j['dist']=(j.strike/j.S-1).abs()
    j=j.loc[j.groupby(['root','expiry']).dist.idxmin()].reset_index(drop=True)
    j['dte']=(j.expiry-dt).dt.days;j['T']=j.dte/365.0
    j['r']=[rate(t,yl) for t in j['T']]
    ivc=iv(j.c_c.values,j.S.values,j.strike.values,j['T'].values,j.r.values,np.ones(len(j)))
    ivp=iv(j.c_p.values,j.S.values,j.strike.values,j['T'].values,j.r.values,-np.ones(len(j)))
    j['iv']=np.nanmean(np.vstack([ivc,ivp]),axis=0) if len(j) else np.nan
    j['strad_pct']=(j.c_c+j.c_p)/j.S;j['nmin']=np.minimum(j.n_c,j.n_p)
    rows=[]
    for r_,g in j.groupby('root'):
        a=g[g.dte<=30].sort_values('dte').tail(1);b=g[g.dte>30].sort_values('dte').head(1)
        row={'date':dt,'ticker':r_,'spot':g.S.iloc[0]}
        for nm,z in (('1',a),('2',b)):
            if len(z):
                z=z.iloc[0];row.update({'dte'+nm:int(z.dte),'iv'+nm:z.iv,'strad_pct'+nm:z.strad_pct,'kdist'+nm:z.dist,'nmin'+nm:int(z.nmin)})
        if len(a) and len(b) and not np.isnan(a.iv.iloc[0]) and not np.isnan(b.iv.iloc[0]):
            t1,t2=a['T'].iloc[0],b['T'].iloc[0];w1,w2=a.iv.iloc[0]**2*t1,b.iv.iloc[0]**2*t2;t=30/365
            row['iv30']=float(np.sqrt(max(w1+(w2-w1)*(t-t1)/(t2-t1),0)/t))
        rows.append(row)
    return pd.DataFrame(rows)
if __name__=='__main__':
    lo=(str(int(min(sys.argv[1:]))-1)+'-06-01') if sys.argv[1:] else '2014-01-01'   # 60d rolling median needs ~3 months of prior year; full file is ~8 GB resident (OOMKilled 9Gi 11-12)
    s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',lo)]).to_pandas()
    s=s[s.date>='2014-01-01'];s['date']=pd.to_datetime(s.date);s['dv']=s.c*s.v
    m=s.pivot_table(index='date',columns='ticker',values='dv').sort_index().rolling(60,min_periods=40).median().shift(1)
    rk=m.rank(axis=1,ascending=False)
    close=s.pivot_table(index='date',columns='ticker',values='c')
    ty=pd.read_parquet(D+'treasury_yields_daily.parquet');ty['date']=pd.to_datetime(ty.date);ty=ty.set_index('date').sort_index().reindex(close.index).ffill()
    es=pd.read_parquet(D+'benzinga_earnings_schedule.parquet',columns=['ticker','date']);es['date']=pd.to_datetime(es.date);es=es.drop_duplicates()
    yrs=sys.argv[1:] or sorted(f[:4] for f in os.listdir(O) if f[:4].isdigit() and f.endswith('.parquet'))
    out=[]
    for y in yrs:
        dates=[d for d in close.index if str(d.year)==y and os.path.exists(O+y+'.parquet')]
        a=[]
        for d in dates:
            tops=set(rk.columns[(rk.loc[d]<=100).values]);sp=close.loc[d].dropna().to_dict()
            a.append((d,tops,{k:v for k,v in sp.items() if k in tops},ty.loc[d]))
        init(y,set().union(*[t[1] for t in a]))   # only roots ever in a day's top-100 are read
        with Pool(4) as pool:   # fork shares the year's options table copy-on-write; keep small (server5 is shared)
            r=[z for z in pool.map(one,a,chunksize=2) if z is not None]
        if r:out.append(pd.concat(r,ignore_index=True));print(y,len(out[-1]),flush=True)
    p=D+'iv30_daily_panel.parquet'
    new=pd.concat(out,ignore_index=True)
    if os.path.exists(p) and sys.argv[1:]:
        old=pd.read_parquet(p);new=pd.concat([old[~old.date.dt.year.astype(str).isin(yrs)],new],ignore_index=True)
    # earnings flag: any earnings date in (date, date+dte2 (or 30 if missing)]
    eg=es.groupby('ticker').date.apply(lambda z:np.sort(z.values)).to_dict()
    def fl(r):
        e=eg.get(r['ticker']);
        if e is None:return False
        end=np.datetime64(r['date'])+np.timedelta64(int(r['dte2']) if r['dte2']==r['dte2'] else 30,'D')
        i=np.searchsorted(e,np.datetime64(r['date']),side='right');return bool(i<len(e) and e[i]<=end)
    new['earn_in_window']=new.apply(fl,axis=1)
    new=new.sort_values(['date','ticker']).reset_index(drop=True)
    new.to_parquet(p+'.part',index=False);os.replace(p+'.part',p);print('iv30',len(new),new.date.min().date(),new.date.max().date(),'iv30 fill',new.iv30.notna().mean())
