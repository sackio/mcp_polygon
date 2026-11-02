"""OECD headline indicators via apis oecd-economic-indicators -> refdata/oecd_vintages.parquet (append-only via _apis_util.merge: captured_at, hash h, backfill).
Presets: leading-indicator, business-confidence, consumer-confidence, cpi-inflation, unemployment-rate, short-term-rate (3m interbank), long-term-rate, gdp-growth; one call per (preset,country) with countries discovered via ALL lastN=1 (windows over all countries were too slow/truncated).
Windows are month-ranges (startPeriod/endPeriod 'YYYY-MM'), halved recursively on the 500-row cap. available_at INFERRED (UTC): monthly period end +40d, quarterly +100d, annual +180d, 12:00Z.
Usage: oecd_stats.py backfill | daily"""
import sys,datetime as dt,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/oecd_vintages.parquet'
P=['leading-indicator','business-confidence','consumer-confidence','cpi-inflation','unemployment-rate','short-term-rate','long-term-rate','gdp-growth']
def ym(i):return f'{i//12:04d}-{i%12+1:02d}'
def pull(p,c,a,b,out,bad):
    r=u.call('oecd-economic-indicators',{'presets':[p],'countries':[c],'startPeriod':ym(a),'endPeriod':ym(b),'maxItems':500,'changes':False},tries=2)
    if r is None:
        if b>a:m=(a+b)//2;pull(p,c,a,m,out,bad);pull(p,c,m+1,b,out,bad)
        else:bad.append((p,c,ym(a)))
        return
    if r.get('truncated') and b>a:
        m=(a+b)//2;pull(p,c,a,m,out,bad);pull(p,c,m+1,b,out,bad);return
    out+=r['items']
def main(back):
    t=dt.date.today();b=t.year*12+t.month-1;a=1960*12 if back else b-14
    out=[];bad=[]
    for p in P:
        r=u.call('oecd-economic-indicators',{'presets':[p],'countries':['ALL'],'lastN':1,'maxItems':500,'changes':False})
        cs=sorted({x['country'] for x in (r or {}).get('items',[])})
        if r is None or r.get('truncated'):print('WARN country discovery incomplete',p,len(cs),flush=True)
        for c in cs:pull(p,c,a,b,out,bad)
        print(p,len(cs),len(out),len(bad),flush=True)
    if not out:return
    d=pd.DataFrame(out)
    def pe(s):
        if 'Q' in s:return pd.Period(s.replace('-',''),'Q').end_time.normalize(),100
        if len(s)==7:return pd.Period(s,'M').end_time.normalize(),40
        return pd.Timestamp(s+'-12-31'),180
    z=d.period.map(pe)
    d['available_at']=[pd.Timestamp(e+pd.Timedelta(days=o),tz='UTC')+pd.Timedelta(hours=12) for e,o in z]
    cols=['preset','dataflow','country','countryName','measure','unit','adjustment','transformation','period','value','status','available_at']
    o=d[[c for c in cols if c in d]].rename(columns={'countryName':'country_name'}).drop_duplicates(['preset','country','measure','unit','adjustment','transformation','period','value'])
    print('rows',len(o),'bad',len(bad),bad[:5],'merged',u.merge(R,o,back))
if __name__=='__main__':main(len(sys.argv)>1 and sys.argv[1]=='backfill')
