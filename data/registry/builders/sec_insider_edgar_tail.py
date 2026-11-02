"""Form 4/4A tail for sec_insider_nonderiv.parquet: filings after the last SEC quarterly data set (which lags ~1 quarter).
Source: EDGAR daily form index + each filing's ownershipDocument XML. Same columns/availability rule as sec_insider_trades.py
(available_at = filing date 23:59 America/New_York). Non-derivative rows, first reporting owner only. Rows carry src='edgar'.
Incremental: re-reads from (max filed of src=='edgar') - 2 days; first run starts 2026-04-01 (day after data-set coverage).
Rows whose accession later appears in a data-set quarter are replaced by sec_insider_trades.py (dedupe on accession).
Rate: <=4 req/s (SEC limit 10 per shared WAN IP). Checkpoints every 10 filing days."""
import os,re,sys,time,threading,requests,pandas as pd,datetime as dt
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_insider_nonderiv.parquet'
H={'User-Agent':'ben@sack.io research'}
START=pd.Timestamp('2026-04-01')
_l=threading.Lock();_n=[0.0]
def get(u):
    for i in range(5):
        with _l:
            w=_n[0]-time.time()
            if w>0:time.sleep(w)
            _n[0]=max(_n[0],time.time())+0.25
        try:r=requests.get(u,headers=H,timeout=60)
        except Exception:time.sleep(2*(i+1));continue
        if r.status_code==200:return r.text
        if r.status_code==404:return None
        time.sleep(5*(i+1))
    return None
def tx(e,p):
    x=e.find(p);return None if x is None else (x.text or '').strip() or None
def parse(acc,u,filed):
    t=get(u)
    if not t:return []
    m=re.search(r'<ownershipDocument>.*</ownershipDocument>',t,re.S)
    if not m:return []
    try:r=ET.fromstring(m.group(0))
    except Exception:return []
    ty=re.search(r'CONFORMED SUBMISSION TYPE:\s*(\S+)',t);ty=ty.group(1) if ty else '4'
    iss=r.find('issuer');ow=r.find('reportingOwner')
    if iss is None or ow is None:return []
    rel=ow.find('reportingOwnerRelationship');tags=[]
    if rel is not None:
        for k,n in(('isDirector','Director'),('isOfficer','Officer'),('isTenPercentOwner','TenPercentOwner'),('isOther','Other')):
            if (tx(rel,k) or '').lower() in('1','true'):tags.append(n)
    base=dict(accession=acc,filed=filed,period_of_report=tx(r,'periodOfReport'),doc_type=ty,issuer_cik=tx(iss,'issuerCik'),
      issuer_ticker=tx(iss,'issuerTradingSymbol'),aff_10b5_1=tx(r,'aff10b5One'),owner_cik=tx(ow,'reportingOwnerId/rptOwnerCik'),
      owner_name=tx(ow,'reportingOwnerId/rptOwnerName'),relationship=','.join(tags) or None,
      owner_title=tx(rel,'officerTitle') if rel is not None else None)
    out=[]
    for n in r.findall('nonDerivativeTable/nonDerivativeTransaction'):
        d=dict(base);d.update(security_title=tx(n,'securityTitle/value'),trans_date=tx(n,'transactionDate/value'),
          code=tx(n,'transactionCoding/transactionCode'),shares=tx(n,'transactionAmounts/transactionShares/value'),
          price=tx(n,'transactionAmounts/transactionPricePerShare/value'),
          acquired_disposed=tx(n,'transactionAmounts/transactionAcquiredDisposedCode/value'),
          shares_owned_after=tx(n,'postTransactionAmounts/sharesOwnedFollowingTransaction/value'),
          direct_indirect=tx(n,'ownershipNature/directOrIndirectOwnership/value'));out.append(d)
    return out
def day(d):
    q=(d.month-1)//3+1
    t=get(f'https://www.sec.gov/Archives/edgar/daily-index/{d.year}/QTR{q}/form.{d:%Y%m%d}.idx')
    if not t:return None
    s={}
    for l in t.splitlines():
        if l.startswith('4 ') or l.startswith('4/A '):
            p=l.split();path=p[-1];ty=p[0]
            if path.endswith('.txt'):s[path.rsplit('/',1)[-1][:-4]]=(ty,'https://www.sec.gov/Archives/'+path)
    return s
def fix(d):
    for c in('period_of_report','trans_date'):d[c]=pd.to_datetime(d[c],errors='coerce')
    d['filed']=pd.to_datetime(d.filed)
    for c in('shares','price','shares_owned_after','issuer_cik','owner_cik'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=(d.filed+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['src']='edgar'
    return d
def merge(old,new):
    if old is not None:
        old=old[~old.accession.isin(set(new.accession))]
        new=pd.concat([old,new],ignore_index=True)
    new=new.sort_values(['filed','accession']).reset_index(drop=True)
    # price_clean/price_flag: as-filed price is often the share count or a dollar total (filer error)
    _bad=((new.price>=1e4)&~new.issuer_ticker.fillna('').str.upper().str.startswith('BRK'))|((new.price==new.shares)&(new.price>1))
    new['price_flag']=_bad.fillna(False).astype(bool);new['price_clean']=new.price.where(~new.price_flag)
    new.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    return new
def main():
    old=pd.read_parquet(O)
    if 'src' not in old:old['src']=None
    e=old[old.src=='edgar']
    start=START if e.empty else max(START,e.filed.max()-pd.Timedelta(days=2))
    if len(sys.argv)>1:start=max(start,pd.Timestamp(sys.argv[1]))
    end=pd.Timestamp(dt.date.today())
    rows=[];nd=0;ds=set(old[old.src!='edgar'].accession)
    for d in pd.date_range(start,end):
        if d.weekday()>=5:continue
        s=day(d)
        if not s:continue
        todo=[(a,u) for a,(ty,u) in s.items() if a.replace('-','') and a not in ds]
        # accession in index path is 18-digit w/o dashes? path file name is dashed accession
        with ThreadPoolExecutor(4) as ex:
            for r in ex.map(lambda x:parse(x[0],x[1],d),todo):rows+=r
        nd+=1;print(d.date(),len(todo),len(rows),flush=True)
        if nd%10==0 and rows:
            old=merge(old,fix(pd.DataFrame(rows)));rows=[]
    if rows:old=merge(old,fix(pd.DataFrame(rows)))
    print('rows',len(old),'edgar',(old.src=='edgar').sum(),'filed max',old.filed.max().date())
main()
