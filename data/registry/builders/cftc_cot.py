"""CFTC Commitments of Traders (weekly) -> refdata/cftc_cot_{legacy,disagg,tff}.parquet.
Source: publicreporting.cftc.gov Socrata (futures-only + futures-and-options-combined, stacked; column scope = 'fut'|'fut_opt').
All source columns kept (numeric where convertible) + report_date (Tuesday as-of) + available_at.
available_at = report_date + 3 days 15:30 America/New_York (Friday release). INFERRED lower bound: CFTC delays the release after federal
holidays (to Monday), and revisions are not versioned (latest vintage). Full refresh each run (~1 min)."""
import io,os,requests,pandas as pd,time
R=os.environ.get('CFTC_OUT','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
S={'legacy':{'fut':'6dca-aqww','fut_opt':'jun7-fc8e'},'disagg':{'fut':'72hh-3qpy','fut_opt':'kh3c-gbw2'},'tff':{'fut':'gpe5-46if','fut_opt':'yw9f-hn96'}}

# quantum-reviewer f833bf1 (12-11): Friday 15:30 ET + 1 business day (holiday-delayed releases), and rows whose release fell in a
# government shutdown are visible only after CFTC's catch-up ended. Catch-up ends are INFERRED conservative bounds (no CFTC
# release-date source held): 2013-11-30, 2019-03-31, 2026-01-31 (the 2025 catch-up end is not yet measured).
SHUTDOWN = [('2013-09-24', '2013-11-19', '2013-11-30 15:30'), ('2018-12-18', '2019-03-05', '2019-03-31 15:30'),
            ('2025-09-30', '2026-01-27', '2026-01-31 15:30')]


def avail(rep):
    from pandas.tseries.holiday import USFederalHolidayCalendar
    from pandas.tseries.offsets import CustomBusinessDay
    # 12-27 quantum-data 429778f9: reports are dated Monday and Wednesday now; +2 days for reports from 2026-12-28 (Monday reports one day sooner, never before their release). Older rows keep +3.
    fri = rep.dt.normalize() + pd.to_timedelta((rep < '2026-12-28').astype(int) + 2, unit='D')
    a = (fri + CustomBusinessDay(calendar=USFederalHolidayCalendar())) + pd.Timedelta(hours=15, minutes=30)
    for lo, hi, end in SHUTDOWN:
        m = (rep >= lo) & (rep <= hi); a = a.where(~m | (a > pd.Timestamp(end)), pd.Timestamp(end))   # max(floor, hold) (quantum-reviewer 0615fb7)
    return a.dt.tz_localize('America/New_York', nonexistent='shift_forward', ambiguous='NaT').dt.tz_convert('UTC')

def pull(i):
    # 11-23: CSV pages parsed straight into DataFrames. The old JSON list-of-dicts path held every row as a Python dict and OOMed at 4.5Gi daily from 11-19.
    out=[];off=0
    while True:
        for k in range(5):
            try:
                r=requests.get(f'https://publicreporting.cftc.gov/resource/{i}.csv',params={'$limit':50000,'$offset':off,'$order':':id'},timeout=180)
                if r.status_code==200:break
            except Exception:pass
            time.sleep(5*(k+1))
        else:raise SystemExit(f'fail {i} {off}')
        j=pd.read_csv(io.BytesIO(r.content),keep_default_na=False,na_values=[''],low_memory=False)
        del r
        if j.empty:break
        out.append(j);off+=len(j)
        if len(j)<50000:break
    return pd.concat(out,ignore_index=True)
for rep,ids in S.items():
    parts=[]
    for sc,i in ids.items():
        d=pull(i);d['scope']=sc;parts.append(d)
    d=pd.concat(parts,ignore_index=True)
    d['report_date']=pd.to_datetime(d.report_date_as_yyyy_mm_dd.str[:10])
    for c in d.columns:
        if c in('report_date','scope','id') or d[c].dtype!=object:continue
        n=pd.to_numeric(d[c],errors='coerce')
        if n.notna().sum()>=0.9*d[c].notna().sum() and d[c].notna().any():d[c]=n
    d['available_at']=avail(d.report_date)
    d=d.drop(columns=[c for c in('id',) if c in d]).sort_values(['report_date','scope','cftc_contract_market_code']).reset_index(drop=True)
    p=R+f'cftc_cot_{rep}.parquet';d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    print(rep,len(d),d.report_date.min().date(),d.report_date.max().date(),flush=True)
