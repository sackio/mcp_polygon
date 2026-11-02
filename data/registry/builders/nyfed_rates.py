"""NY Fed markets API -> refdata/nyfed_reference_rates.parquet (+ nyfed_rates_snapshots.parquet, nyfed_repo_ops.parquet, nyfed_soma_summary.parquet).
reference rates: every effectiveDate x type (SOFR,EFFR,OBFR,TGCR,BGCR + SOFRAI averages/index), latest vintage; revisionIndicator kept.
available_at = effectiveDate + 1 business day 08:00 America/New_York (INFERRED from NY Fed publication schedule; US federal holidays not
excluded => lower bound). nyfed_rates_snapshots.parquet is append-only: every run records the last 15 effective dates with captured_at so
revisions/first prints are kept from 2026-10-15 forward (history before that is latest-vintage only).
SOMA weekly as of Wednesday: available_at = asOfDate + 1 day 16:15 ET (INFERRED)."""
import os,sys,requests,pandas as pd,time,datetime as dt
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
B='https://markets.newyorkfed.org/api/'
def get(u,p=None):
    for k in range(5):
        try:
            r=requests.get(B+u,params=p,timeout=120)
            if r.status_code==200:return r.json()
        except Exception:pass
        time.sleep(3*(k+1))
    return None
def rng(a,b,step=366):
    s=a
    while s<=b:
        yield s,min(b,s+pd.Timedelta(days=step-1));s+=pd.Timedelta(days=step)
today=pd.Timestamp.today().normalize()
def rates(a,b):
    rows=[]
    for s,e in rng(a,b):
        for path in('rates/all/search.json','rates/secured/sofrai/search.json'):
            j=get(path,{'startDate':s.date().isoformat(),'endDate':e.date().isoformat()})
            if j:rows+=j.get('refRates',[])
    d=pd.DataFrame(rows)
    return d
full=not os.path.exists(R+'nyfed_reference_rates.parquet')
a=pd.Timestamp('2000-01-01') if full else today-pd.Timedelta(days=20)
d=rates(a,today)
if len(d):
    d['effectiveDate']=pd.to_datetime(d.effectiveDate)
    for c in d.columns:
        if c not in('effectiveDate','type','revisionIndicator'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=((d.effectiveDate+pd.offsets.BDay(1))+pd.Timedelta(hours=8)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d=d.drop_duplicates(['effectiveDate','type'],keep='last')
    p=R+'nyfed_reference_rates.parquet'
    if not full:
        o=pd.read_parquet(p);k=set(zip(d.effectiveDate,d.type));o=o[[ (x,y) not in k for x,y in zip(o.effectiveDate,o.type)]];d=pd.concat([o,d],ignore_index=True)
    d=d.sort_values(['effectiveDate','type']).reset_index(drop=True);d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    print('rates',len(d),d.effectiveDate.min().date(),d.effectiveDate.max().date())
    # append-only snapshot of recent prints
    s=d[d.effectiveDate>=today-pd.Timedelta(days=15)].copy();s['captured_at']=pd.Timestamp.now('UTC')
    sp=R+'nyfed_rates_snapshots.parquet'
    if os.path.exists(sp):
        o=pd.read_parquet(sp);last=o.sort_values('captured_at').groupby(['effectiveDate','type']).tail(1)
        m=s.merge(last,on=['effectiveDate','type'],how='left',suffixes=('','_o'));chg=(m.percentRate.ne(m.percentRate_o)&~(m.percentRate.isna()&m.percentRate_o.isna()))|m.revisionIndicator.fillna('').ne(m.revisionIndicator_o.fillna(''))
        s=s[chg.values]
        s=pd.concat([o,s],ignore_index=True)
    s.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp);print('snapshots',len(s))
# repo ops (all, last N years chunked)
rows=[]
for st,en in rng(pd.Timestamp('2014-01-01') if full or not os.path.exists(R+'nyfed_repo_ops.parquet') else today-pd.Timedelta(days=30),today,180):
    j=get('rp/results/search.json',{'startDate':st.date().isoformat(),'endDate':en.date().isoformat()})
    if j:rows+=j.get('repo',{}).get('operations',[])
if rows:
    r=pd.json_normalize(rows,sep='_')
    if 'details' in r:r=r.drop(columns='details')
    for c in r.columns:
        if r[c].dtype==object:
            n=pd.to_numeric(r[c],errors='coerce')
            if n.notna().sum()>=0.9*r[c].notna().sum() and r[c].notna().any():r[c]=n
    dc='operationDate' if 'operationDate' in r else r.columns[0]
    r[dc]=pd.to_datetime(r[dc]);r['available_at']=(r[dc]+pd.Timedelta(hours=14)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    p=R+'nyfed_repo_ops.parquet'
    if os.path.exists(p):r=pd.concat([pd.read_parquet(p),r],ignore_index=True).drop_duplicates(subset=[c for c in r.columns if c!='available_at'],keep='last')
    r.sort_values(dc).reset_index(drop=True).to_parquet(p+'.part',index=False);os.replace(p+'.part',p);print('repo',len(r))
j=get('soma/summary.json')
if j:
    s=pd.DataFrame(j['soma']['summary']);s['asOfDate']=pd.to_datetime(s.asOfDate)
    for c in s.columns:
        if c!='asOfDate':s[c]=pd.to_numeric(s[c],errors='coerce')
    s['available_at']=(s.asOfDate+pd.Timedelta(days=1,hours=16,minutes=15)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    p=R+'nyfed_soma_summary.parquet';s.to_parquet(p+'.part',index=False);os.replace(p+'.part',p);print('soma',len(s),s.asOfDate.max().date())
