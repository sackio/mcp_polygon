#!/usr/bin/env python3
"""EUR-Lex regulations/directives/decisions via apis eu-legislation -> refdata/eu_legislation_vintages.parquet (cols celex,documentType,date,title,inForce,eurLexUrl,cellarUri,available_at,h,captured_at,backfill).
`date` = the act's own document date (adoption/signature), NOT the Official Journal publication date. available_at: backfill rows = date+31d 00:00 UTC (MODELLED; weekly PIT audit 12-06 measured date->first daily capture on 217 acts: p50 1.9d, p90 10.5d, max 26.5d, so the old +3d was early on 92 of 217); daily-captured rows = capture time (exact upper bound). inForce changes append a new row.
Usage: eu_legislation.py [backfill|daily]. backfill: monthly windows 1990-01.., halved when truncated."""
import sys,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/eu_legislation_vintages.parquet'
def get(a,b):
    r=u.call('eu-legislation',{'dateFrom':a,'dateTo':b,'maxItems':500},tries=3)
    if r is None:return None,True
    return r['items'],r['truncated']
def stamp(df,back):
    d=pd.to_datetime(df['date'],utc=True)
    df['available_at']=d+pd.Timedelta(days=31) if back else pd.Timestamp.now(tz='UTC');return df
def win(a,b,out,depth=0):
    it,tr=get(a,b)
    if tr and it is not None and depth<5 and a<b:   # split only on truncation; a failed call is not retried by bisection (12-01: 45d window x 2^5 leaves x 3 tries stalled registry-regen 3h)
        m=(pd.Timestamp(a)+(pd.Timestamp(b)-pd.Timestamp(a))/2).strftime('%Y-%m-%d')
        win(a,m,out,depth+1);win((pd.Timestamp(m)+pd.Timedelta(days=1)).strftime('%Y-%m-%d'),b,out,depth+1);return
    if it is None:print('FAILED',a,b,flush=True);return
    out+=it
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
if mode=='backfill':
    n=0
    for y in range(1990,pd.Timestamp.now().year+1):
        out=[]
        for m in pd.period_range(f'{y}-01',f'{y}-12',freq='M'):
            if m.start_time>pd.Timestamp.now():break
            win(m.start_time.strftime('%Y-%m-%d'),m.end_time.strftime('%Y-%m-%d'),out)
        if out:n=u.merge(P,stamp(pd.DataFrame(out).drop_duplicates('celex'),True),True)
        print(y,len(out),n,flush=True)
    print('done',n)
else:
    out=[];win((pd.Timestamp.now()-pd.Timedelta(days=45)).strftime('%Y-%m-%d'),pd.Timestamp.now().strftime('%Y-%m-%d'),out)
    print('rows',u.merge(P,stamp(pd.DataFrame(out).drop_duplicates('celex'),False),False) if out else 'fail')
