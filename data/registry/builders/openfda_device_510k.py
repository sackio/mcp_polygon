#!/usr/bin/env python3
"""openFDA device 510(k) clearances -> refdata/openfda_device_510k.parquet (one row per k_number).
Cols: k_number, applicant, contact?, decision_date, date_received, decision_code, decision_description, clearance_type, product_code, device_name,
advisory_committee, review_advisory_committee, third_party_flag, expedited_review_flag, statement_or_summary, available_at.
PIT: decision_date is the SE/NSE decision; openFDA is a periodic extract and the public database posts clearances ~weekly, so true visibility lags
decision_date by days-weeks. available_at = decision_date + 7d 00:00 ET (INFERRED, deliberately conservative; measure lag with first-seen captures later).
Full re-pull each run by decision-date year windows (skip limit 25000)."""
import os,requests,pandas as pd,time
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
def get(p):
    for k in range(5):
        try:
            r=requests.get('https://api.fda.gov/device/510k.json',params=p,timeout=120)
            if r.status_code==200:return r.json()
            if r.status_code==404:return {'results':[]}
        except Exception:pass
        time.sleep(4*(k+1))
    raise SystemExit('fail '+str(p))
C=['k_number','applicant','decision_date','date_received','decision_code','decision_description','clearance_type','product_code','device_name','advisory_committee','review_advisory_committee','third_party_flag','expedited_review_flag','statement_or_summary']
rows={}
for y in range(1976,pd.Timestamp.today().year+1):
    sk=0
    while True:
        j=get({'search':f'decision_date:[{y}0101 TO {y}1231]','limit':1000,'skip':sk});res=j.get('results',[])
        for a in res:rows[a['k_number']]={c:a.get(c) for c in C}
        if len(res)<1000:break
        sk+=1000
        if sk>=25000:print('SKIP LIMIT',y);break
d=pd.DataFrame(list(rows.values()),columns=C)
for c in('decision_date','date_received'):d[c]=pd.to_datetime(d[c],errors='coerce')
d['available_at']=(d.decision_date+pd.Timedelta(days=7)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d=d.sort_values(['decision_date','k_number']).reset_index(drop=True)
p=R+'openfda_device_510k.parquet';d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
print(len(d),d.decision_date.min().date(),d.decision_date.max().date(),d.decision_code.value_counts().head(5).to_dict())
