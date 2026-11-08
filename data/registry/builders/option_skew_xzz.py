#!/usr/bin/env python3
"""option_skew_xzz: per (date, root) Xing-Zhang-Zhao (2010) implied-vol skew from OPRA day_aggs last-trade closes (options_day_top500).
OTM put = put with K/S closest to 0.95 within [0.80,0.95]; ATM call = call with K/S closest to 1.00 within [0.95,1.05]; both traded (v>0),
both from the SAME expiry = the nearest expiry with 10<=DTE<=60 that has both legs. skew = put_iv - call_iv.
S = unadjusted stock close on the same date; r = treasury_yields_daily interpolated 1m/3m/1y at T; BS with q=0 (dividends ignored).
dv_rank = PIT rank by trailing-60d median dollar volume through D-1 (filter <=500 for the top-500 universe). Non-adjusted roots only.
Output refdata/option_skew_xzz.parquet. Reuses iv30_daily_panel.py's BS/IV/rate code. Usage: option_skew_xzz.py [--full] [YYYY ...]
Incremental by default (11-08 memory cut for k8s 12Gi): for a year already in the output, only dates after its last date are computed; the
year table is read with a date filter (row-group pruning) and the stock pivots are built from the last 150 days only (60d rolling rank needs
~61 sessions). --full recomputes the named years from the whole table."""
import os,sys,numpy as np,pandas as pd,pyarrow.parquet as pq
from multiprocessing import Pool
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from iv30_daily_panel import iv,rate,D,O
O=os.environ.get('OT_DIR',O)   # test override
G={}
def init(y,start=None):
    o=pd.read_parquet(O+y+'.parquet',columns=['date','root','adj','expiry','cp','strike','c','v','n'],
        filters=[('date','>=',start)] if start is not None else None);o=o[~o.adj&(o.v>0)].reset_index(drop=True)
    G['o']=o;G['ix']=o.groupby('date').indices
def one(a):
    dt,spot,rank,yl=a
    ii=G['ix'].get(dt)
    if ii is None:return None
    x=G['o'].iloc[ii].copy();x['S']=x.root.map(spot);x=x.dropna(subset=['S'])
    x['dte']=(x.expiry-dt).dt.days;x=x[(x.dte>=10)&(x.dte<=60)];x['ks']=x.strike/x.S
    p=x[(x.cp=='P')&(x.ks>=.80)&(x.ks<=.95)].copy();p['d']=(p.ks-.95).abs()
    c=x[(x.cp=='C')&(x.ks>=.95)&(x.ks<=1.05)].copy();c['d']=(c.ks-1).abs()
    if p.empty or c.empty:return None
    p=p.loc[p.groupby(['root','expiry']).d.idxmin()];c=c.loc[c.groupby(['root','expiry']).d.idxmin()]
    j=p.merge(c,on=['root','expiry','dte','S'],suffixes=('_p','_c'))
    if j.empty:return None
    j=j.sort_values('dte').groupby('root').head(1).reset_index(drop=True)
    T=j.dte.values/365.0;r=np.array([rate(t,yl) for t in T])
    j['put_iv']=iv(j.c_p.values,j.S.values,j.strike_p.values,T,r,-np.ones(len(j)))
    j['call_iv']=iv(j.c_c.values,j.S.values,j.strike_c.values,T,r,np.ones(len(j)))
    j['skew']=j.put_iv-j.call_iv;j['date']=dt;j['dv_rank']=j.root.map(rank);j['r']=r
    return j.rename(columns={'S':'spot','ks_p':'put_ks','ks_c':'call_ks','strike_p':'put_strike','strike_c':'call_strike','c_p':'put_close','c_c':'call_close',
                             'v_p':'put_v','v_c':'call_v','n_p':'put_n','n_c':'call_n'})[
        ['date','root','dv_rank','spot','expiry','dte','r','put_strike','put_ks','put_close','put_v','put_n','put_iv','call_strike','call_ks','call_close','call_v','call_n','call_iv','skew']]
if __name__=='__main__':
    FULL='--full' in sys.argv;args=[a for a in sys.argv[1:] if a!='--full']
    p=os.environ.get('SKEW_OUT',D+'option_skew_xzz.parquet')
    yrs=args or sorted(f[:4] for f in os.listdir(O) if f[:4].isdigit() and f.endswith('.parquet'))
    last={}
    if os.path.exists(p) and args and not FULL:
        dd=pd.read_parquet(p,columns=['date']).date;last={y:dd[dd.dt.year==int(y)].max() for y in yrs}
        last={y:v for y,v in last.items() if pd.notna(v)}
    st0=[last.get(y,pd.Timestamp(y+'-01-01')) for y in yrs] if (args and not FULL) else []   # a new year starts from Jan 1, not 2014
    lo='2014-01-01' if not st0 else (min(st0)-pd.Timedelta(days=150)).strftime('%Y-%m-%d')
    s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',lo)]).to_pandas()
    s=s[s.date>=lo];s['date']=pd.to_datetime(s.date);s['dv']=s.c*s.v
    rk=s.pivot_table(index='date',columns='ticker',values='dv').sort_index().rolling(60,min_periods=40).median().shift(1).rank(axis=1,ascending=False)
    close=s.pivot_table(index='date',columns='ticker',values='c');del s
    ty=pd.read_parquet(D+'treasury_yields_daily.parquet');ty['date']=pd.to_datetime(ty.date);ty=ty.set_index('date').sort_index().reindex(close.index).ffill()
    out=[];cut={}
    for y in yrs:
        if not os.path.exists(O+y+'.parquet'):continue
        st=last.get(y);ds=[d for d in close.index if str(d.year)==y and (st is None or d>st)]
        if not ds:print(y,'no new days; last',st.date() if st is not None else '-',flush=True);continue
        init(y,ds[0] if st is not None else None);cut[y]=ds[0]
        a=[(d,close.loc[d].dropna().to_dict(),rk.loc[d].dropna().to_dict(),ty.loc[d]) for d in ds]
        with Pool(3) as pool:   # fork shares the year's table copy-on-write
            r=[z for z in pool.map(one,a,chunksize=4) if z is not None]
        G.clear()
        if r:out.append(pd.concat(r,ignore_index=True));print(y,len(out[-1]),'rows from',ds[0].date(),flush=True)
    if not out:print('skew: nothing new');sys.exit(0)
    new=pd.concat(out,ignore_index=True)
    if os.path.exists(p) and args:
        old=pd.read_parquet(p);keep=np.ones(len(old),bool)
        for y,c in cut.items():keep&=~((old.date.dt.year==int(y))&(old.date>=c))
        new=pd.concat([old[keep],new],ignore_index=True)
    new=new.sort_values(['date','root']).reset_index(drop=True)
    new.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    print('skew',len(new),new.date.min().date(),new.date.max().date(),'skew fill',round(new['skew'].notna().mean(),3))   # new.skew is the DataFrame method
