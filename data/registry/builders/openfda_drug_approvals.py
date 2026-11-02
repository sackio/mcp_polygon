"""openFDA Drugs@FDA -> refdata/openfda_drug_submissions.parquet: one row per application x submission (all submission types/statuses).
Columns: application_number,sponsor_name,submission_type,submission_number,submission_status,submission_status_date,submission_class_code,
review_priority,brand_name,generic_name(first product active ingredients ;-joined),dosage_form,route,marketing_status,application_docs_date(min),available_at.
PIT: submission_status_date (action date) is the event date; openFDA is a periodic extract (last_updated in meta) so true visibility lags the action
by days. available_at = status_date + 1 day 00:00 ET (INFERRED, optimistic). Full re-pull each run (~29k applications, by status-date year windows)."""
import os,requests,pandas as pd,time,json
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
def get(p):
    for k in range(5):
        try:
            r=requests.get('https://api.fda.gov/drug/drugsfda.json',params=p,timeout=120)
            if r.status_code==200:return r.json()
            if r.status_code==404:return {'results':[]}
        except Exception:pass
        time.sleep(4*(k+1))
    raise SystemExit('fail '+str(p))
rows=[];seen=set()
yrs=range(1939,pd.Timestamp.today().year+1)
for y in yrs:
    sk=0
    while True:
        j=get({'search':f'submissions.submission_status_date:[{y}0101 TO {y}1231]','limit':1000,'skip':sk})
        res=j.get('results',[])
        for a in res:
            pr=(a.get('products') or [{}])[0]
            ai=';'.join(x.get('name','') for x in pr.get('active_ingredients',[]))
            for s in a.get('submissions',[]) or []:
                dt=s.get('submission_status_date')
                if not dt or not str(dt).startswith(str(y)):continue
                k=(a['application_number'],s.get('submission_type'),s.get('submission_number'))
                if k in seen:continue
                seen.add(k)
                docs=[x.get('date') for x in s.get('application_docs',[]) or [] if x.get('date')]
                rows.append((a['application_number'],a.get('sponsor_name'),s.get('submission_type'),s.get('submission_number'),s.get('submission_status'),dt,
                  s.get('submission_class_code'),s.get('review_priority'),pr.get('brand_name'),ai,pr.get('dosage_form'),pr.get('route'),pr.get('marketing_status'),min(docs) if docs else None))
        if len(res)<1000:break
        sk+=1000
        if sk>=25000:print('SKIP LIMIT',y);break
d=pd.DataFrame(rows,columns=['application_number','sponsor_name','submission_type','submission_number','submission_status','submission_status_date','submission_class_code','review_priority','brand_name','generic_name','dosage_form','route','marketing_status','application_docs_date'])
d['submission_status_date']=pd.to_datetime(d.submission_status_date,format='%Y%m%d',errors='coerce')
d['application_docs_date']=pd.to_datetime(d.application_docs_date,errors='coerce')
d['available_at']=(d.submission_status_date+pd.Timedelta(days=1)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d=d.sort_values(['submission_status_date','application_number']).reset_index(drop=True)
p=R+'openfda_drug_submissions.parquet';d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
print(len(d),d.submission_status_date.min().date(),d.submission_status_date.max().date())
