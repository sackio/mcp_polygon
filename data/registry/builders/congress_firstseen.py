#!/usr/bin/env python3
"""Congress PTR first-seen recorder: polls House Clerk FD search + Senate eFD PTR search and stamps first_seen_at
per filingId (House DocID / Senate report UUID; same keys as congress_trades.filingId).
Output: data/refdata/congress_ptr_firstseen.parquet (filingId, chamber, member, filedDate, first_seen_at UTC, url, seed).
seed=True rows were already listed on the first poll (first_seen_at is NOT a measurement for them).
Run from host cron every 15 min; the script itself skips outside 06:00-20:00 ET. Last line starts 'firstseen'."""
import os,re,sys,json,datetime as dt,requests,pandas as pd
from zoneinfo import ZoneInfo
P=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata','congress_ptr_firstseen.parquet')
now=dt.datetime.now(dt.timezone.utc);et=now.astimezone(ZoneInfo('America/New_York'))
if len(sys.argv)<2 and not (6<=et.hour<20): print('firstseen skip',et.strftime('%H:%M'));sys.exit(0)
UA={'User-Agent':'Mozilla/5.0 research-script'}
def house():
    o=[]
    for y in sorted({et.year,(et-dt.timedelta(days=20)).year}):
        r=requests.post('https://disclosures-clerk.house.gov/FinancialDisclosure/ViewMemberSearchResult',data={'LastName':'','FilingYear':y,'State':'','District':''},headers=UA,timeout=60);r.raise_for_status()
        for u,i,name in re.findall(r'href="(public_disc/ptr-pdfs/\d{4}/(\d+)\.pdf)"[^>]*>([^<]*)<',r.text):
            o.append({'filingId':i,'chamber':'House','member':name.strip(),'filedDate':None,'url':'https://disclosures-clerk.house.gov/'+u})
    if len(o)<100: raise RuntimeError('house list too short %d'%len(o))
    return o
def senate():
    s=requests.Session();s.headers.update(UA);h='https://efdsearch.senate.gov/search/home/'
    t=re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"',s.get(h,timeout=30).text).group(1)
    s.post(h,data={'prohibition_agreement':'1','csrfmiddlewaretoken':t},headers={'Referer':h},timeout=30);c=s.cookies.get('csrftoken');o=[];st=0
    start=(et-dt.timedelta(days=30)).strftime('%m/%d/%Y 00:00:00')
    while True:
        j=s.post('https://efdsearch.senate.gov/search/report/data/',data={'start':st,'length':100,'report_types':'[11]','filer_types':'[]','submitted_start_date':start,'submitted_end_date':'','candidate_state':'','senator_state':'','office_id':'','first_name':'','last_name':'','csrfmiddlewaretoken':c},headers={'Referer':'https://efdsearch.senate.gov/search/','X-CSRFToken':c},timeout=30).json()
        if j.get('result')!='ok': raise RuntimeError('senate '+str(j)[:200])
        for f,l,n,a,d in j['data']:
            m=re.search(r'href="(/search/view/(?:ptr|paper)/([^/]+)/)"',a)
            if m: o.append({'filingId':m.group(2),'chamber':'Senate','member':n,'filedDate':pd.to_datetime(d).date().isoformat(),'url':'https://efdsearch.senate.gov'+m.group(1)})
        st+=100
        if st>=j['recordsTotal']: break
    return o
rows=[];err=[]
for fn in (house,senate):
    try: rows+=fn()
    except Exception as e: err.append(fn.__name__+': '+str(e)[:150])
old=pd.read_parquet(P) if os.path.exists(P) else None
new=pd.DataFrame(rows).drop_duplicates('filingId') if rows else pd.DataFrame(columns=['filingId'])
if old is not None: new=new[~new.filingId.isin(old.filingId)]
seeded=set(old.chamber) if old is not None else set()
if len(new):
    new['first_seen_at']=pd.Timestamp(now);new['seed']=~new.chamber.isin(seeded)
    out=pd.concat([old,new],ignore_index=True) if old is not None else new
    out.to_parquet(P+'.tmp',index=False);os.replace(P+'.tmp',P)
if len(new) and not new.seed.all():  # parse trades for new filings now, not at the 07:00 regen
    import subprocess;subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'congress_trades.py')],check=False,timeout=480)
    subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'congress_ptr_public.py')],check=False,timeout=600)
if not err: open(P+'.checked','a').close();os.utime(P+'.checked')   # ran OK, maybe nothing new: build_catalog reads this as fresh (STALE 12-29 after a quiet holiday week)
print('firstseen',now.strftime('%Y-%m-%dT%H:%MZ'),'new',len(new),'total',(0 if old is None else len(old))+len(new),'ERR '+' | '.join(err) if err else '')
# Work is written and printed above. "terminate called without an active exception" at interpreter exit (job 29931225, massive/p9h):
# a native thread (pyarrow/requests pool) still alive at teardown aborts the process after success. Flush and exit directly.
sys.stdout.flush();sys.stderr.flush();os._exit(0)
