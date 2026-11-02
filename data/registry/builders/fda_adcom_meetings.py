"""2026-10-16 v2: apis now merges Federal Register notices (announcedDate = FR publication date = PIT announcement; available_at_announced = announcedDate 23:59 ET, INFERRED same-day). Key mkey = url or FR document.
apis fda-advisory-committee-meetings (fda.gov calendar, 2016+) -> refdata/fda_adcom_meetings.parquet. APPEND-ONLY state-change table.
Key url; a row is appended when the state hash (status,lastUpdated,briefing/minutes/voting posted flags,materials,applications,products,sponsors,startDateTime) changes. captured_at = when WE saw that state.
available_at = captured_at (exact, for rows with backfill=False). Backfill rows (first run 2026-10-16) show the CURRENT state only: available_at = captured_at (not PIT), and available_at_conservative = max(startDateTime,lastUpdated) for past meetings -- INFERRED: first-posting time is not in the source (only fda.gov lastUpdated).
Gateway caps 100 items per call -> date windows split recursively. Daily run: meetingDate -30d..+400d (changes catch upcoming, postponed, cancelled). Env START overrides backfill start."""
import os,re,sys,json,hashlib,requests,pandas as pd,datetime as dt
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fda_adcom_meetings.parquet'
U='https://api.pushbuild.com/fda-advisory-committee-meetings/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
def q(a,b):
    body={'dateFrom':a.isoformat(),'dateTo':b.isoformat(),'maxItems':2000,'includeDetails':True,'includeNoticeText':False}
    for k in range(4):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=body,timeout=290);r.raise_for_status();return r.json()
        except Exception as e:print('retry',a,b,str(e)[:80],flush=True)
def win(a,b,out):
    j=q(a,b)
    if j is None:print('FAIL',a,b,flush=True);return
    n=len(j['items'])
    if (j.get('truncated') or n>=100) and (b-a).days>=1:
        m=a+(b-a)/2;win(a,m,out);win(m+dt.timedelta(days=1),b,out);return
    if j.get('truncated') or n>=100:print('TRUNC',a,b,n,flush=True)
    out+=j['items']
old=pd.read_parquet(O) if os.path.exists(O) else None
back=old is None;today=dt.date.today()
a=dt.date.fromisoformat(os.environ['START']) if os.environ.get('START') else (dt.date(2016,1,1) if back else today-dt.timedelta(days=30))
b=today+dt.timedelta(days=400)
rows=[];win(a,b,rows);print('fetched',len(rows),flush=True)
if not rows:sys.exit('no rows fetched (gateway down?); existing parquet left unchanged')
d=pd.DataFrame(rows)
for c in('url','federalRegisterDocument','committee'):
    if c not in d:d[c]=None
d['mkey']=d.url.fillna(d.federalRegisterDocument.astype(str)).fillna(d.meetingDate.astype(str)+'|'+d.committee.astype(str))
d=d.drop_duplicates('mkey')
J=lambda x:json.dumps(x,default=str,sort_keys=True) if isinstance(x,(list,dict)) else x
for c in d.columns:
    if d[c].map(lambda x:isinstance(x,(list,dict))).any():d[c]=d[c].map(J)
S=['source','announcedDate','federalRegisterDocument','status','lastUpdated','briefingDocsPosted','minutesPosted','votingResultsPosted','materials','applications','products','sponsors','startDateTime']
d['state_hash']=d[[c for c in S if c in d]].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.sha1(s.encode()).hexdigest())
now=pd.Timestamp.now(tz='UTC');d['captured_at']=now;d['available_at']=now;d['backfill']=back
st=pd.to_datetime(d.startDateTime,utc=True,errors='coerce');lu=pd.to_datetime(d.lastUpdated,utc=True,errors='coerce')
ad=pd.to_datetime(d.announcedDate,errors='coerce') if 'announcedDate' in d else pd.Series(pd.NaT,index=d.index)
d['available_at_announced']=(ad+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d['available_at_conservative']=pd.concat([st,lu],axis=1).max(axis=1).where(st<now)
if old is not None:
    if 'mkey' not in old:old['mkey']=old.url
    seen=set(zip(old.mkey,old.state_hash));d=d[[k not in seen for k in zip(d.mkey,d.state_hash)]];d['backfill']=False
out=d if old is None else pd.concat([old,d],ignore_index=True)
out=out.sort_values(['meetingDate','mkey','captured_at']).reset_index(drop=True)
out.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
print('fda_adcom_meetings',len(out),'new',len(d),out.status.value_counts().to_dict(),out.meetingDate.min(),out.meetingDate.max())
