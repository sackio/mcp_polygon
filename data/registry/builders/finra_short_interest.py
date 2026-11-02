"""FINRA consolidated short interest (api.finra.org, public) -> refdata/finra_short_interest.parquet.
Columns: settlement_date,ticker,issue_name,market,short_interest,prev_short_interest,change,change_pct,avg_daily_volume,days_to_cover,split_flag,revision_flag,available_at.
History in the API starts ~2017 (204 before). Incremental: re-pulls the last 2 months each run (revisions) and replaces them.
available_at = settlement_date + 7 US business days, 18:00 America/New_York (FINRA's published ~7bd lag; conservative END of that day, INFERRED not per-file stamped)."""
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
bd=CustomBusinessDay(calendar=USFederalHolidayCalendar())
d['available_at']=((d.settlement_date+7*bd)+pd.Timedelta(hours=18)).dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
for c in('short_interest','prev_short_interest','change','avg_daily_volume'):d[c]=pd.to_numeric(d[c],errors='coerce')
for c in('change_pct','days_to_cover'):d[c]=pd.to_numeric(d[c],errors='coerce')
if old is not None:d=pd.concat([old[old.settlement_date<start],d],ignore_index=True)
d=d.drop_duplicates(['settlement_date','ticker','market'],keep='last').sort_values(['settlement_date','ticker']).reset_index(drop=True)
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('rows',len(d),'dates',d.settlement_date.nunique(),d.settlement_date.min().date(),d.settlement_date.max().date())
