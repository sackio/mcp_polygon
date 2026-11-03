"""Statistics Latvia + Statistics Slovenia (PxWeb via apis) headline presets cpi/gdp/unemployment -> refdata/stats_latvia_slovenia_vintages.parquet (append-only, captured_at, hash, backfill).
Windowed by 3 years past the 500-row cap. `updated` is TABLE-level metadata (kept as table_updated; not a release stamp). available_at INFERRED (UTC): monthly = period end +30d, quarterly = period end +60d, 08:00Z. First-seen vintages accumulate from captured_at.
Usage: stats_baltic_si.py backfill | daily"""
import sys,datetime as dt,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S={'statistics-latvia-data':'LV','statistics-slovenia-data':'SI'};P=['cpi','gdp','unemployment']
def pull(s,p,back):
    if not back:
        r=u.call(s,{'presets':[p],'maxItems':500,'lastN':8});return (r['items'] if r else []),r is None
    out=[];bad=False;y0=2000;now=dt.date.today().year
    for y in range(y0,now+1,3):
        e=min(y+2,now);q=p=='gdp'
        b={'presets':[p],'maxItems':500,'fromPeriod':f'{y}Q1' if q else f'{y}M01','toPeriod':f'{e}Q4' if q else f'{e}-12'}
        r=u.call(s,b)
        if r is None:print('FAIL',s,p,y);bad=True;continue
        if r['truncated']:print('TRUNC',s,p,y);bad=True
        out+=r['items']
    return out,bad
def pe(c):
    return pd.Period(c.replace('M','-'),'M').end_time.normalize() if 'Q' not in c else pd.Period(c).end_time.normalize()
def build(back):
    rows=[];bad=0
    for s,cc in S.items():
        for p in P:
            it,f=pull(s,p,back);bad+=f
            for x in it:x['country']=cc
            rows+=it;print(s,p,len(it),f,flush=True)
    if not rows:return
    d=pd.DataFrame(rows).drop_duplicates(['country','table','series','period','value'])
    d['pend']=d.periodCode.map(pe);q=d.periodCode.str.contains('Q')
    d['available_at']=[pd.Timestamp(e+pd.Timedelta(days=60 if k else 30),tz='UTC')+pd.Timedelta(hours=8) for e,k in zip(d.pend,q)]
    d['frequency']=['Q' if k else 'M' for k in q]
    o=d[['country','preset','table','tableTitle','series','period','periodCode','frequency','value','unit','updated','available_at']].rename(columns={'tableTitle':'table_title','periodCode':'period_code','updated':'table_updated'})
    print('rows',len(o),'bad',bad,'merged',u.merge(R+'stats_latvia_slovenia_vintages.parquet',o,back))
    if not bad:open(R+'stats_latvia_slovenia_vintages.parquet.checked','a').close();__import__('os').utime(R+'stats_latvia_slovenia_vintages.parquet.checked')  # ran OK, nothing new: tells build_catalog the dataset is current though its mtime is old
if __name__=='__main__':build(len(sys.argv)>1 and sys.argv[1]=='backfill')
