"""US Census trade by HS code (apis us-trade-imports-exports) -> data/refdata/us_trade_hs_monthly.parquet.
Two scopes in one table (col scope): 'world_hs2' = all HS2 chapters, world total; 'by_country' = HS_BYCOUNTRY codes (HS4/HS6) x every partner country+group.
Cols per apis: month, flow, hsCode, hsLevel, description, country, countryCode, valueUsd, valueYearToDateUsd, quantity, unit, yoyChangePct, isCountryGroup.
available_at = 5th of month M+2, 08:30 ET (INFERRED: Census FT-900 releases ~5 weeks after month end; exact release date not in source). Append-only on value change (Census revises; annual revision in June).
Daily run: last 4 months (re-pull catches revisions). START=YYYY-MM env = backfill start. Windows split so each call <500 rows."""
import os,sys,datetime as dt,pandas as pd
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import call,merge
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_trade_hs_monthly.parquet'
HS=os.environ.get('HS_BYCOUNTRY','8542,8541,8471,8517,8703,8708,2709,2710,2711,1001,1005,1201,7108,7403,2844,3004,8802,8411,8479,9018').split(',')
st=os.environ.get('START');back=bool(st)
today=dt.date.today();m_end=(today.replace(day=1)-dt.timedelta(days=1)).strftime('%Y-%m')
def mon_add(m,k):
    y,mm=int(m[:4]),int(m[5:]);t=y*12+mm-1+k;return f'{t//12:04d}-{t%12+1:02d}'
a=st or mon_add(m_end,-3);bad=[];rows=[]
def pull(body,a,b):
    j=call('us-trade-imports-exports',dict(body,monthFrom=a,monthTo=b,maxItems=500))
    if j is None:bad.append((str(body)[:40],a,b));return []
    if j.get('truncated') or j['count']>=500:
        if a==b:
            if 'flows' not in body:return pull(dict(body,flows=['imports']),a,b)+pull(dict(body,flows=['exports']),a,b)
            bad.append(('TRUNC',str(body)[:40],a));return j['items']
        n=(int(b[:4])*12+int(b[5:]))-(int(a[:4])*12+int(a[5:]));m=mon_add(a,n//2);return pull(body,a,m)+pull(body,mon_add(m,1),b)
    return j['items']
d=a
while d<=m_end:
    e=min(mon_add(d,11),m_end)
    for x in pull({},d,e):x['scope']='world_hs2';rows.append(x)
    for h in HS:
        for x in pull({'hsCodes':[h],'byCountry':True},d,e):x['scope']='by_country';rows.append(x)
    print('chunk',d,e,len(rows),flush=True);d=mon_add(e,1)
x=pd.DataFrame(rows).drop_duplicates()
x['available_at']=pd.to_datetime(x.month+'-01')+pd.DateOffset(months=2,days=4,hours=8,minutes=30)
x['available_at']=x.available_at.dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
print('rows',merge(O,x,back),'months',x.month.min(),x.month.max(),'bad',bad[:5])
