"""ClinicalTrials.gov v2 -> refdata/clinicaltrials_studies.parquet (latest state, ~607k studies) + clinicaltrials_changes.parquet
(append-only: new studies and changes in status/phase/lastUpdate/completion dates with captured_at; baseline = full snapshot 2026-10-15).
available_at (first appearance) = studyFirstPostDate 00:00 ET (date only; INFERRED visible by next day). Later fields (status, dates, phase)
are the CURRENT value; their PIT time is last_update_post_date at best and exact only in clinicaltrials_changes.captured_at.
Columns: nct_id,title,status,phase,study_type,sponsor,sponsor_class,conditions(;-joined),enrollment,first_submit_date,first_post_date,
last_update_post_date,primary_completion_date,completion_date,available_at."""
import os,requests,pandas as pd,time
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
F='NCTId,BriefTitle,OverallStatus,Phase,StudyType,LeadSponsorName,LeadSponsorClass,Condition,EnrollmentCount,StudyFirstSubmitDate,StudyFirstPostDate,LastUpdatePostDate,PrimaryCompletionDate,CompletionDate'
rows=[];tok=None
while True:
    p={'pageSize':1000,'fields':F}
    if tok:p['pageToken']=tok
    for k in range(5):
        try:
            r=requests.get('https://clinicaltrials.gov/api/v2/studies',params=p,timeout=120)
            if r.status_code==200:break
        except Exception:pass
        time.sleep(4*(k+1))
    else:raise SystemExit('fail')
    j=r.json()
    for s in j['studies']:
        ps=s['protocolSection'];i=ps.get('identificationModule',{});st=ps.get('statusModule',{});sp=ps.get('sponsorCollaboratorsModule',{}).get('leadSponsor',{})
        dm=ps.get('designModule',{})
        rows.append((i.get('nctId'),i.get('briefTitle'),st.get('overallStatus'),';'.join(dm.get('phases',[])) or None,dm.get('studyType'),sp.get('name'),sp.get('class'),
          ';'.join(ps.get('conditionsModule',{}).get('conditions',[])) or None,dm.get('enrollmentInfo',{}).get('count'),st.get('studyFirstSubmitDate'),
          st.get('studyFirstPostDateStruct',{}).get('date'),st.get('lastUpdatePostDateStruct',{}).get('date'),
          st.get('primaryCompletionDateStruct',{}).get('date'),st.get('completionDateStruct',{}).get('date')))
    tok=j.get('nextPageToken')
    if not tok:break
d=pd.DataFrame(rows,columns=['nct_id','title','status','phase','study_type','sponsor','sponsor_class','conditions','enrollment','first_submit_date','first_post_date','last_update_post_date','primary_completion_date','completion_date'])
for c in('first_submit_date','first_post_date','last_update_post_date','primary_completion_date','completion_date'):d[c]=pd.to_datetime(d[c],errors='coerce')
d['available_at']=d.first_post_date.dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
sp=R+'clinicaltrials_studies.parquet';cp=R+'clinicaltrials_changes.parquet';now=pd.Timestamp.now('UTC')
key=['status','phase','last_update_post_date','primary_completion_date','completion_date']
if os.path.exists(sp):
    o=pd.read_parquet(sp,columns=['nct_id']+key)
    m=d[['nct_id']+key].merge(o,on='nct_id',how='left',suffixes=('','_o'),indicator=True)
    ch=(m._merge=='left_only').values.copy()
    for k in key:ch|=(m[k].fillna(pd.Timestamp(0) if 'date' in k else '').ne(m[k+'_o'].fillna(pd.Timestamp(0) if 'date' in k else ''))&(m._merge=='both')).values
    c=d[ch][['nct_id']+key].copy();c['captured_at']=now
    if len(c):
        if os.path.exists(cp):c=pd.concat([pd.read_parquet(cp),c],ignore_index=True)
        c.to_parquet(cp+'.part',index=False);os.replace(cp+'.part',cp)
    print('changed',int(ch.sum()))
else:
    c=d[['nct_id']+key].copy();c['captured_at']=now;c.to_parquet(cp,index=False)
d.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp);print('studies',len(d),d.first_post_date.min().date(),d.first_post_date.max().date())
