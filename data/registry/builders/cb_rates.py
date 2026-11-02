"""Central-bank / official-rate series via apis (ecb-data-portal, bank-of-england-rates, bank-of-canada-rates) -> refdata/{ecb,boe,boc}_rates_vintages.parquet.
One preset per call; windows are split recursively when a call truncates (500-row cap). Vintage table via _apis_util.merge (append-only, captured_at, hash, backfill).
available_at INFERRED (UTC): daily series (median gap <=4d) = obs date +1d 12:00Z; monthly = month end +45d; quarterly/annual = period end +100d. First-seen vintages accumulate from captured_at.
Usage: cb_rates.py backfill | daily"""
import sys,time,datetime as dt,requests,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SRC={'ecb':('ecb-data-portal','period','startPeriod','endPeriod',['deposit-facility-rate','main-refinancing-rate','marginal-lending-rate','estr','euribor-3m','euribor-1y','yield-2y','yield-5y','yield-10y','yield-30y','m1-growth','m3-growth','loans-to-corporations-growth','mortgage-rate','corporate-loan-rate','unemployment-rate','usd-eur','gbp-eur','jpy-eur','chf-eur','cny-eur'],1999),
'boe':('bank-of-england-rates','date','startDate','endDate',['bank-rate','sonia','gilt-5y','gilt-10y','gilt-20y','implied-inflation-5y','implied-inflation-10y','mortgage-2y-fixed-75ltv','mortgage-2y-fixed-60ltv','mortgage-3y-fixed-75ltv','mortgage-5y-fixed-75ltv','mortgage-approvals','m4-growth','notes-and-coin','lending-to-corporations','usd-gbp','eur-gbp','jpy-gbp'],1975),
'boc':('bank-of-canada-rates','date','startDate','endDate',['policy-rate','corra','prime-rate','tbill-1m','tbill-3m','bond-2y','bond-3y','bond-5y','bond-7y','bond-10y','bond-long','real-return-bond','mortgage-5y','gic-5y','cpi','cpi-sa','cpi-trim','cpi-median','cpi-common','cpix-yoy','commodity-price-index','total-assets','usd-cad','eur-cad','gbp-cad','jpy-cad','cny-cad','mxn-cad','aud-cad','chf-cad'],1990)}
def _call(slug,body,tries=4):
    for i in range(tries):
        try:
            r=requests.post(f'http://192.168.1.168:8091/{slug}/run',json=body,headers={'X-RapidAPI-Proxy-Secret':u.S},timeout=300)
            if r.status_code==200:return r.json()
            if r.status_code==400 and 'no data' in r.text:return {'items':[],'truncated':False}
        except Exception:pass
        time.sleep(5*(i+1))
    return None
def pull(slug,sk,ek,preset,a,b,out,depth=0):
    r=_call(slug,{'presets':[preset],sk:a.isoformat(),ek:b.isoformat(),'maxItems':500},tries=3)
    if r is None:out.append(('FAIL',preset,a,b));return
    if r.get('truncated') and (b-a).days>1 and depth<12:
        m=a+(b-a)/2;pull(slug,sk,ek,preset,a,m,out,depth+1);pull(slug,sk,ek,preset,m+dt.timedelta(1),b,out,depth+1);return
    out.extend(r['items'])
def build(k,back):
    slug,dk,sk,ek,presets,y0=SRC[k];today=dt.date.today();a=dt.date(y0,1,1) if back else today-dt.timedelta(45)
    allr=[];fails=[]
    for p in presets:
        buf=[];pull(slug,sk,ek,p,a,today,buf)
        fails+=[x for x in buf if isinstance(x,tuple)];allr+=[x for x in buf if isinstance(x,dict)]
    print(k,'rows',len(allr),'fails',fails[:5],len(fails))
    if not allr:return
    d=pd.DataFrame(allr);d['obs']=d[dk].astype(str)
    if 'frequency' not in d:d['frequency']=None
    ped=[]
    for s,g in d.groupby('series'):
        pass
    d['pe']=pd.to_datetime(d.obs.map(lambda s:s if len(s)==10 else (pd.Period(s,'M').end_time.strftime('%Y-%m-%d') if len(s)==7 else s+'-12-31')))
    gap=d.sort_values('pe').groupby('series').pe.apply(lambda x:x.drop_duplicates().diff().median().days if x.nunique()>1 else 365)
    off=gap.map(lambda g:1 if g<=4 else (45 if g<=40 else 100))
    d['av_off']=d.series.map(off)
    d['available_at']=[pd.Timestamp(p+pd.Timedelta(days=int(o)),tz='UTC')+pd.Timedelta(hours=12 if o==1 else 0) for p,o in zip(d.pe,d.av_off)]
    out=d[['series','preset','title','frequency','obs','value','available_at']].rename(columns={'obs':'date'})
    out['date']=out.date.astype(str)
    print(k,'merged',u.merge(R+f'{k}_rates_vintages.parquet',out,back))
if __name__=='__main__':
    back=len(sys.argv)>1 and sys.argv[1]=='backfill'
    for k in (sys.argv[2:] or SRC):build(k,back)
