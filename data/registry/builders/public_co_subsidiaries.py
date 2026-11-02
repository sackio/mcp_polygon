"""S&P 1500 (latest sp_index_constituents) -> apis public-company-subsidiaries: 10-K Ex.21 subsidiaries + new state entity registrations.
Outputs (append-only vintages, hash h, captured_at, backfill) in data/refdata:
  public_co_exhibit21_subsidiaries.parquet  key cik,tenKFiled,subsidiary,jurisdiction; available_at = tenKFiled 23:59 ET (INFERRED; EDGAR acceptance time not in source)
  public_co_state_registrations.parquet     key state,entityId; available_at: live rows (backfill=False) = captured_at (exact first-seen);
                                            backfill rows = registered date + 30d 23:59 ET (INFERRED, conservative; states publish with lag)
Modes: FULL=1 -> whole universe, registeredFrom=2015-01-01 (backfill). Default daily: rotating 1/14 slice by ordinal day, registeredFrom=today-90d.
Per-company calls (cap 500 rows; if truncated, registeredFrom is advanced in yearly steps to collect the rest). 3 workers."""
import os,sys,json,hashlib,time,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
E21=R+'public_co_exhibit21_subsidiaries.parquet';REG=R+'public_co_state_registrations.parquet'
S=[l.split('=',1)[1].strip() for l in open('/mnt/nas/data/code/apis/jobs-api/.env.secret') if '=' in l][0]
U='http://192.168.1.168:8091/public-company-subsidiaries/run'
def call(t,frm):
    for i in range(4):
        try:
            r=requests.post(U,json={'companies':[t],'registeredFrom':frm,'maxItems':500},headers={'X-RapidAPI-Proxy-Secret':S},timeout=300)
            if r.status_code==200:return r.json()
        except Exception:pass
        time.sleep(5*(i+1))
    return None
def pull(t,frm):
    j=call(t,frm)
    if j is None:return t,None,True
    it=j['items'];tr=False
    if j.get('truncated') or j['count']>=500:
        reg=[x for x in it if x['recordType']=='registration']
        e21=[x for x in it if x['recordType']=='exhibit21']
        y=int(frm[:4])+1;last=max([x['registered'] for x in reg if x.get('registered')],default=None)
        # re-pull from latest registered seen (sorted ascending assumed unknown) in yearly steps
        seen={json.dumps(x,sort_keys=True) for x in it}
        for yy in range(int(frm[:4]),dt.date.today().year+1):
            k=call(t,f'{yy}-01-01')
            if k is None:tr=True;continue
            for x in k['items']:
                s=json.dumps(x,sort_keys=True)
                if s not in seen:seen.add(s);it.append(x)
            if k.get('truncated'):tr=True
    return t,it,tr
def h(d,cols):return d[cols].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.md5(s.encode()).hexdigest()[:16])
def merge(path,new,key,back):
    if new.empty:return 0
    now=pd.Timestamp.now(tz='UTC');new['h']=h(new,[c for c in new.columns if c not in('available_at',)]);new['captured_at']=now;new['backfill']=back
    if os.path.exists(path):
        old=pd.read_parquet(path);new=new[~new.h.isin(set(old.h))]
        if new.empty:return 0
        if not back and not new.empty and 'registered' in new:pass
        new=pd.concat([old,new],ignore_index=True)
    new.to_parquet(path+'.part',index=False);os.replace(path+'.part',path);return len(new)
def main():
    c=pd.read_parquet(R+'sp_index_constituents.parquet');c=c[c.asof_date==c.asof_date.max()]
    T=sorted(set(c.symbol.str.upper().str.replace('.','-',regex=False)))
    full=os.environ.get('FULL')=='1'
    if full:frm='2015-01-01'
    else:
        n=dt.date.today().toordinal()%14;T=T[n::14];frm=(dt.date.today()-dt.timedelta(days=90)).isoformat()
    only=os.environ.get('ONLY')
    if only:T=only.split(',')
    e,r,bad,trs=[],[],[],[]
    with ThreadPoolExecutor(3) as ex:
        for i,(t,it,tr) in enumerate(ex.map(lambda t:pull(t,frm),T)):
            if it is None:bad.append(t);continue
            if tr:trs.append(t)
            for x in it:(e if x['recordType']=='exhibit21' else r).append(x)
            if (i+1)%50==0:print('prog',i+1,len(T),len(e),len(r),flush=True)
    now=pd.Timestamp.now(tz='UTC')
    if e:
        d=pd.DataFrame(e).drop(columns=['recordType']);d['tenKFiled']=pd.to_datetime(d.tenKFiled)
        d['available_at']=(d.tenKFiled+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
        d=d.drop_duplicates();print('exhibit21 rows',merge(E21,d,None,full))
    if r:
        d=pd.DataFrame(r).drop(columns=['recordType']);d['matchedBy']=d.matchedBy.map(lambda v:','.join(v) if isinstance(v,list) else v)
        d['registered']=pd.to_datetime(d.registered,errors='coerce')
        a=(d.registered+pd.Timedelta(days=30,hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
        d['available_at']=a if full else pd.Series(now,index=d.index)
        d=d.drop_duplicates(subset=[c for c in d.columns if c!='available_at']);print('registration rows',merge(REG,d,None,full))
    print('companies',len(T),'failed',bad,'truncated',trs)
main()
