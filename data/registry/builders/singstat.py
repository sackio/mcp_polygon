"""Singapore SingStat headline series via apis singapore-singstat-data -> refdata/singstat_vintages.parquet (append-only, captured_at, hash, backfill).
Pages with startPeriod past the 500-row cap. dataLastUpdated is TABLE-level (dd/mm/yyyy), kept as data_last_updated. available_at INFERRED (UTC): monthly = period end +30d, quarterly = period end +45d, 04:00Z (~12:00 SGT). First-seen vintages accumulate from captured_at.
Usage: singstat.py backfill | daily"""
import sys,datetime as dt,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
P=["cpi","core-inflation","gdp","unemployment","retail-sales","industrial-production","nodx"]
def pull(p,back):
    out=[];sp=None
    while True:
        b={'presets':[p],'maxItems':500}
        if back:
            if sp:b['startPeriod']=sp
            else:b['lastN']=5000
        else:b['lastN']=8
        r=u.call('singapore-singstat-data',b)
        if r is None:print('FAIL',p,sp);return out,True
        it=r['items'];out+=it
        if not (back and r.get('truncated') and it):break
        mx=max(x['period'] for x in it)
        if mx==sp:print('STUCK',p,sp);return out,True
        sp=mx
    return out,False
def pe(s):
    if 'Q' in s:y,q=s.split('Q');return pd.Period(f'{y}Q{q}').end_time.normalize()
    return pd.Period(s,'M').end_time.normalize()
def build(back):
    rows=[];bad=0
    for p in P:
        it,f=pull(p,back);bad+=f;rows+=it;print(p,len(it),f,flush=True)
    if not rows:return
    d=pd.DataFrame(rows).drop_duplicates(['table','seriesNo','period','value'])
    d['pend']=d.period.map(pe);q=d.frequency.str.startswith('Q')
    d['available_at']=[pd.Timestamp(e+pd.Timedelta(days=45 if k else 30),tz='UTC')+pd.Timedelta(hours=4) for e,k in zip(d.pend,q)]
    d['data_last_updated']=pd.to_datetime(d.dataLastUpdated,format='%d/%m/%Y',errors='coerce').dt.strftime('%Y-%m-%d')
    o=d[['preset','table','tableTitle','seriesNo','series','period','periodLabel','value','unit','frequency','adjustment','dataSource','data_last_updated','available_at']].rename(columns={'tableTitle':'table_title','seriesNo':'series_no','periodLabel':'period_label','dataSource':'data_source'})
    print('rows',len(o),'bad',bad,'merged',u.merge(R+'singstat_vintages.parquet',o,back))
if __name__=='__main__':build(len(sys.argv)>1 and sys.argv[1]=='backfill')
