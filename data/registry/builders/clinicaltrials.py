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
# 11-17: format='ISO8601'. The API mixes YYYY-MM and YYYY-MM-DD; inferred formats turned whichever was not first into NaT, flipping ~600k studies daily.
for c in('first_submit_date','first_post_date','last_update_post_date','primary_completion_date','completion_date'):d[c]=pd.to_datetime(d[c],errors='coerce',format='ISO8601')
d['available_at']=d.first_post_date.dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
def compact(c):
    """drop rows whose key values equal the same study's previous captured row (false 'changes'); as-of answers are unchanged.
    Column-wise vectorised compare on arrow strings (a row-wise join of 6.6M rows OOMed 6Gi)."""
    c=c.sort_values(['nct_id','captured_at'],kind='stable').reset_index(drop=True)
    same=(c.nct_id==c.nct_id.shift()).to_numpy()
    for k in key:   # date cols: NaT matches anything (history before 11-17 carries parse-flip NaTs); a real date removal is dropped too (rare)
        v=c[k].astype('string[pyarrow]')
        if 'date' in k:v=v.groupby(c.nct_id.values,sort=False).ffill()   # compare against the last known date, not a parse-flip NaT
        eq=(v==v.shift()).fillna(False).to_numpy(dtype=bool)|(v.isna()&v.shift().isna()).to_numpy(dtype=bool)
        if 'date' in k:eq|=v.isna().to_numpy(dtype=bool)   # NaT with no earlier date in this study
        same&=eq
    print('compact',len(c),'->',int((~same).sum()),flush=True);return c[~same].reset_index(drop=True)
sp=R+'clinicaltrials_studies.parquet';cp=R+'clinicaltrials_changes.parquet';now=pd.Timestamp.now('UTC')
key=['status','phase','last_update_post_date','primary_completion_date','completion_date']
if os.path.exists(sp):
    o=pd.read_parquet(sp,columns=['nct_id']+key)
    m=d[['nct_id']+key].merge(o,on='nct_id',how='left',suffixes=('','_o'),indicator=True)
    ch=(m._merge=='left_only').values.copy()
    # 11-17: compare as normalized strings. The old fillna/ne compare flagged ~all 604k studies as changed on some days
    # (dtype drift between the API frame and the stored parquet), bloating clinicaltrials_changes to 6.6M rows and OOM-ing the regen.
    _n=lambda x:(pd.to_datetime(x,errors='coerce').dt.strftime('%Y-%m-%d') if 'date' in x.name.removesuffix('_o') else x.astype('string')).fillna('').astype(str)
    for k in key:ch|=(_n(m[k]).values!=_n(m[k+'_o']).values)&(m._merge=='both').values
    c=d[ch][['nct_id']+key].copy();c['captured_at']=now
    if len(c):
        if os.path.exists(cp):c=compact(pd.concat([pd.read_parquet(cp,dtype_backend='pyarrow'),c],ignore_index=True))
        c.to_parquet(cp+'.part',index=False);os.replace(cp+'.part',cp)
    print('changed',int(ch.sum()))
else:
    c=d[['nct_id']+key].copy();c['captured_at']=now;c.to_parquet(cp,index=False)
d.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp);print('studies',len(d),d.first_post_date.min().date(),d.first_post_date.max().date())
open(cp+'.checked','a').close();os.utime(cp+'.checked')   # both files written or nothing changed: build_catalog reads this as fresh (changes read STALE 12-28 after four quiet days)
