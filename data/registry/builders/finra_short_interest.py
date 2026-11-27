"""FINRA consolidated short interest (api.finra.org, public) -> refdata/finra_short_interest.parquet.
Columns: settlement_date,ticker,issue_name,market,short_interest,prev_short_interest,change,change_pct,avg_daily_volume,days_to_cover,split_flag,revision_flag,available_at.
History in the API starts ~2017 (204 before). Incremental: re-pulls the last 2 months each run (revisions).
available_at = settlement_date + 7 US business days, 18:00 America/New_York (FINRA's published ~7bd lag; conservative END of that day, INFERRED not
per-file stamped) for the FIRST version of a (settlement_date, ticker, market).
APPEND-ONLY (quantum-reviewer 11-27 38e6a337): a refetch whose values differ from the newest stored version of that key appends a NEW row with
available_at = this run's capture time (the first capture that saw the revised value); the old row stays. Readers take the newest version with
available_at <= t (registry latest_per [settlement_date, ticker, market]). Rows revised in place before this change (revision_flag 'R', original
value lost) were restamped once (2026-11-27, scratch finra_legacy_restamp.py) to that run's time, so they are invisible before it."""
import os,requests,pandas as pd,datetime as dt
from pandas.tseries.offsets import CustomBusinessDay
from pandas.tseries.holiday import USFederalHolidayCalendar
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/finra_short_interest.parquet'
U='https://api.finra.org/data/group/otcMarket/name/consolidatedShortInterest'
H={'Accept':'application/json','Content-Type':'application/json','User-Agent':'ben@sack.io research'}
def pull(a,b):
    out=[];off=0
    while True:
        body={'dateRangeFilters':[{'fieldName':'settlementDate','startDate':a,'endDate':b}],'limit':5000,'offset':off}
        for i in range(5):
            r=requests.post(U,json=body,headers=H,timeout=120)
            if r.status_code in(200,204):break
            import time;time.sleep(3*(i+1))
        else:raise RuntimeError(f'FINRA {r.status_code}')
        rows=r.json() if r.content.strip() else []
        out+=rows
        if len(rows)<5000:return out
        off+=5000
CAL=os.path.join(os.path.dirname(os.path.abspath(__file__)),'finra_si_calendar.tsv')
def _good_fridays(y0,y1):
    out=[]
    for y in range(y0,y1+1):   # Anonymous Gregorian Easter; FINRA is closed Good Friday (the federal calendar is not)
        a=y%19;b=y//100;c=y%100;dd=b//4;e=b%4;f=(b+8)//25;g=(b-f+1)//3;h=(19*a+b-dd-g+15)%30;i=c//4;k=c%4;l=(32+2*e+2*i-h-k)%7;m=(a+11*h+22*l)//451
        mo=(h+l-7*m+114)//31;da=((h+l-7*m+114)%31)+1;out.append(pd.Timestamp(y,mo,da)-pd.Timedelta(days=2))
    return out
def avail(sd):
    """FINRA's published dissemination date for the settlement (finra_si_calendar.tsv, 2017-2026) at 18:00 ET; a settlement not in the calendar
    falls back to 7 business days (federal holidays + Good Friday) at 18:00 ET. Measured 11-27: the old federal-only rule was a day EARLY on 9 of 240
    settlements (every Good Friday week). 2017-2021 calendar dates are FINRA's Exchange Receipt Date, the only date those schedules carried: +1 business day."""
    cal=pd.read_csv(CAL,sep='	',comment='#',names=['s','p'],parse_dates=['s','p'],engine='python').set_index('s')['p']
    bd=CustomBusinessDay(calendar=USFederalHolidayCalendar(),holidays=_good_fridays(2015,2035))
    u=pd.Series(pd.to_datetime(sd.unique()))   # per settlement date, then mapped (4M rows share ~240 dates)
    rule=u.map(lambda x:x+7*bd)
    c=u.map(cal)
    c=c.where(u>=pd.Timestamp('2022-01-01'),c.map(lambda x:x+bd if pd.notna(x) else x))   # 2017-2021 schedules give only the Exchange Receipt Date: +1 bd to publication (quantum-reviewer 11-27)
    day=pd.concat([c.fillna(rule),rule],axis=1).max(axis=1)   # never earlier than the rule either
    at=(day+pd.Timedelta(hours=18)).dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
    return sd.map(dict(zip(u,at)))
old=pd.read_parquet(O) if os.path.exists(O) else None
start=pd.Timestamp('2017-01-01') if old is None else (old.settlement_date.max()-pd.Timedelta(days=62)).normalize()
rows=[];m=start.replace(day=1)
while m<=pd.Timestamp.today():
    e=(m+pd.offsets.MonthEnd(0));rows+=pull(m.strftime('%Y-%m-%d'),e.strftime('%Y-%m-%d'));m=e+pd.Timedelta(days=1)
d=pd.DataFrame(rows)
if d.empty:print('no rows');raise SystemExit
d=d.rename(columns={'settlementDate':'settlement_date','symbolCode':'ticker','issueName':'issue_name','marketClassCode':'market','currentShortPositionQuantity':'short_interest','previousShortPositionQuantity':'prev_short_interest','changePreviousNumber':'change','changePercent':'change_pct','averageDailyVolumeQuantity':'avg_daily_volume','daysToCoverQuantity':'days_to_cover','stockSplitFlag':'split_flag','revisionFlag':'revision_flag'})
d=d[['settlement_date','ticker','issue_name','market','short_interest','prev_short_interest','change','change_pct','avg_daily_volume','days_to_cover','split_flag','revision_flag']]
d['settlement_date']=pd.to_datetime(d.settlement_date)
d['available_at']=avail(d.settlement_date)
for c in('short_interest','prev_short_interest','change','avg_daily_volume'):d[c]=pd.to_numeric(d[c],errors='coerce')
for c in('change_pct','days_to_cover'):d[c]=pd.to_numeric(d[c],errors='coerce')
VALS=['issue_name','short_interest','prev_short_interest','change','change_pct','avg_daily_volume','days_to_cover','split_flag','revision_flag']
K=['settlement_date','ticker','market']
now=pd.Timestamp.now(tz='UTC').floor('s')
d=d.drop_duplicates(K,keep='last')
if old is not None:
    last=old.sort_values('available_at').drop_duplicates(K,keep='last')
    m=d.merge(last[K+VALS],on=K,how='left',suffixes=('','_old'),indicator=True)
    new_key=m['_merge']=='left_only'
    same=pd.Series(True,index=m.index)
    for c in VALS:
        a,b=m[c],m[c+'_old']
        same&=(a==b)|(a.isna()&b.isna())
    rev=(~new_key)&(~same)
    m.loc[rev,'available_at']=now   # first capture that saw the revised value
    add=m[new_key|rev][d.columns]
    d=pd.concat([old,add],ignore_index=True)
    print('appended new',int(new_key.sum()),'revised',int(rev.sum()))
d=d.sort_values(K+['available_at']).reset_index(drop=True)
assert not d.duplicated(K+['available_at']).any()
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('rows',len(d),'dates',d.settlement_date.nunique(),d.settlement_date.min().date(),d.settlement_date.max().date())
