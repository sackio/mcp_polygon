"""apis exchange-listing-notices -> refdata/exchange_listing_notices.parquet. Event types deficiency (8-K Item 3.01), delisting (Form 25/25-NSE), newListing (8-A12B), ipo (Nasdaq calendar).
One row per (eventType, accessionNumber) [ipo: (dealId, ipoStatus, date)]; amendments (8-K/A etc.) are separate accessions = separate rows (form column). Append-only, captured_at.
available_at = filedDate 23:59 ET (CONSERVATIVE: apis gives filedDate only, no acceptance time; real acceptance is earlier same day, usually); ipo rows: date 00:00 ET (calendar date, INFERRED).
Monthly windows from 2005-01 (first run; a full backfill takes hours), nightly re-reads the last 10 days. Lists joined with ';'. Env START=YYYY-MM overrides the start.
Checkpoint every 6 windows."""
import os,re,sys,time,requests,pandas as pd
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/exchange_listing_notices.parquet'
U='http://192.168.1.168:8091/exchange-listing-notices/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
H={'X-RapidAPI-Proxy-Secret':v}
def pull(et,a,b):
    for k in range(3):
        try:
            r=requests.post(U,headers=H,json={'eventTypes':[et],'dateFrom':str(a.date()),'dateTo':str(b.date()),'maxItems':10000},timeout=290)
            if r.status_code==200:
                j=r.json()
                if j.get('truncated'):print('TRUNC',et,a.date(),b.date(),j.get('count'),flush=True)
                return j.get('items',[])
        except Exception:pass
        time.sleep(5*(k+1))
    print('FAIL',et,a.date(),b.date(),flush=True);return None
def save(rows,old):
    d=pd.DataFrame(rows)
    if d.empty:return old
    for c in d.columns:
        if d[c].map(lambda x:isinstance(x,list)).any():d[c]=d[c].map(lambda x:';'.join(map(str,x)) if isinstance(x,list) else x)
    f=pd.to_datetime(d.get('filedDate'),errors='coerce');dd=pd.to_datetime(d.get('date'),errors='coerce')
    base=f.where(f.notna(),dd)
    def et(s,h,m):return (s+pd.Timedelta(hours=h,minutes=m)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['available_at']=et(base,23,59).where(f.notna(),et(base,0,0))
    d['captured_at']=pd.Timestamp.now('UTC')
    d['row_key']=d.eventType+'|'+d.accessionNumber.fillna(d.dealId.astype(str)+'|'+d.ipoStatus.astype(str)+'|'+d.date.astype(str)) if 'dealId' in d else d.eventType+'|'+d.accessionNumber
    if old is not None:
        d=d[~d.row_key.isin(set(old.row_key))] if 'row_key' in old else d
        d=pd.concat([old,d],ignore_index=True)
    d=d.drop_duplicates('row_key').sort_values(['available_at','row_key']).reset_index(drop=True)
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O);return d
old=pd.read_parquet(O) if os.path.exists(O) else None
today=pd.Timestamp.today().normalize()
start=pd.Timestamp(os.environ.get('START','2005-01')+('-01' if len(os.environ.get('START','2005-01'))==7 else '')) if old is None else today-pd.Timedelta(days=10)
wins=[];a=start
while a<=today:
    b=min((a+pd.offsets.MonthBegin(1))-pd.Timedelta(days=1),today) if old is None else today
    wins.append((a,b));a=b+pd.Timedelta(days=1)
rows=[];n=0
for a,b in wins:
    for et in('deficiency','delisting','newListing','ipo'):
        it=pull(et,a,b)
        if it:rows+=it
    n+=1
    if n%6==0 and rows:old=save(rows,old);rows=[];print('ckpt',a.date(),len(old),flush=True)
old=save(rows,old)
print('exchange_listing_notices',len(old),old.groupby('eventType').size().to_dict())
