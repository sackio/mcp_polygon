"""apis us-economic-releases (BLS/BEA, 28 indicators) -> refdata/us_economic_releases.parquet. APPEND-ONLY vintage table.
Key (indicator, period, value). available_at = releasedAt (UTC; BLS calendar / BEA file publish time).
First run = history backfill: values are CURRENT REVISED figures, rows flagged backfill_revised=True (NOT point-in-time).
Daily run: last 4 periods per indicator; a row is appended when (indicator, period, value) is new, captured_at = now, backfill_revised=False.
First print of a period captured from 2026-10-15 on = earliest backfill_revised==False row. Gateway cap 500 rows per call -> one indicator per call."""
import os,re,sys,requests,pandas as pd
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_economic_releases.parquet'
U='https://api.pushbuild.com/us-economic-releases/run'
IND="cpi cpi_core cpi_nsa cpi_core_nsa cpi_food cpi_energy cpi_shelter cpi_services_ex_energy cpi_core_goods payrolls payrolls_private avg_hourly_earnings avg_weekly_hours unemployment_rate u6_rate participation_rate ppi_final_demand ppi_core jolts_openings jolts_quits jolts_hires gdp_growth gdp_real pce_price pce_core_price personal_income pce_nominal saving_rate".split()
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
old=pd.read_parquet(O) if os.path.exists(O) else None
back=old is None
now=pd.Timestamp.now(tz='UTC')
rows=[]
for i in IND:
    body={'indicators':[i],'latestOnly':False,'periods':(1200 if back else 4)}
    if back:body['dateFrom']='1997-01-01'
    for k in range(3):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=body,timeout=280);r.raise_for_status();j=r.json();break
        except Exception as e:
            j=None;print('retry',i,e)
    if not j:print('FAIL',i);continue
    if j.get('truncated'):print('TRUNC',i,j.get('count'))
    rows+=j['items']
d=pd.DataFrame(rows)
if len(d):
    d=d[['indicator','label','agency','seriesId','release','frequency','period','periodStart','value','units','change','pctChange','pctChangeYoY','releasedAt','sourceUpdatedAt']]
    d['available_at']=pd.to_datetime(d.releasedAt,utc=True,errors='coerce');d=d.drop(columns='releasedAt')
    d['captured_at']=now;d['backfill_revised']=back
    if old is not None:
        k=lambda x:x.indicator+'|'+x.period+'|'+x.value.round(6).astype(str)
        d=d[~k(d).isin(set(k(old)))]
        out=pd.concat([old,d],ignore_index=True)
    else:out=d
    out.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    print('us_economic_releases new',len(d),'total',len(out),'backfill' if back else 'daily')
