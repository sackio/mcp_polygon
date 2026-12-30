"""Form 4/4A tail for sec_insider_nonderiv.parquet: filings after the last SEC quarterly data set (which lags ~1 quarter).
Source: EDGAR daily form index + each filing's ownershipDocument XML. Same columns/availability rule as sec_insider_trades.py
(available_at = filing date 23:59 America/New_York). A filing first written after 07:00 ET of the next EDGAR day (SEC posted the
day's index late, as for 2026-12-29) gets the time of the write instead; a filing already in the file keeps its stamp.
Runs 06:01 ET; the 12:01 run only works when the last EDGAR day is still missing. Non-derivative rows, first reporting owner only. Rows carry src='edgar'.
Incremental: re-reads from (max filed of src=='edgar') - 2 days; first run starts 2026-04-01 (day after data-set coverage).
Rows whose accession later appears in a data-set quarter are replaced by sec_insider_trades.py (dedupe on accession).
line_no = position of the transaction in the filing's non-derivative table, from 1: two lots of a filing can agree on every other column.
A filing that EDGAR lists on two days keeps its first day (two filings did so by 2026-12).
Rate: <=4 req/s (SEC limit 10 per shared WAN IP). Checkpoints every 10 filing days."""
import os,re,sys,time,threading,requests,pandas as pd,datetime as dt
sys_=__import__('sys');sys_.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _edgar_calendar import open_on_or_after,is_open
from zoneinfo import ZoneInfo;NY=ZoneInfo('America/New_York')
_open=lambda s:s.map({x:pd.Timestamp(open_on_or_after(x.date())) for x in pd.DatetimeIndex(s.dropna().unique())})   # EDGAR dated held filings on closed days until 2019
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
    for i,n in enumerate(r.findall('nonDerivativeTable/nonDerivativeTransaction'),1):
        d=dict(base);d.update(line_no=i,security_title=tx(n,'securityTitle/value'),trans_date=tx(n,'transactionDate/value'),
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
    for c in('period_of_report','trans_date'):d[c]=pd.to_datetime(d[c].astype('string').str.slice(0,10),format='%Y-%m-%d',errors='coerce')   # some filers write 2026-03-25-05:00
    d['filed']=pd.to_datetime(d.filed)
    for c in('shares','price','shares_owned_after','issuer_cik','owner_cik'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=(_open(d.filed)+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['src']='edgar'
    return d
def stamp(new,old,now):
    """available_at of the new rows: the stamp an accession already has, else now for a late one, else the filing-date rule."""
    due=new.filed.map({x:pd.Timestamp(open_on_or_after(x.date()+dt.timedelta(1))).replace(hour=7).tz_localize(NY) for x in new.filed.unique()})
    late=pd.to_datetime(due,utc=True)<now;a=new.available_at.where(~late,now.floor('s'))
    return new.accession.map(old).astype(a.dtype).fillna(a)
def merge(new):
    """11-17: streaming merge, one row group in memory (the pandas full-file merge needed several GB and could not get a k8s slot).
    Old rows whose accession is re-fetched are dropped; new rows are appended. Equivalent to the old sort because every new row has
    filed >= the re-read start, which is after all quarterly data-set rows and after every kept edgar row. price_flag is row-wise,
    so it is computed on the new rows only."""
    import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
    new=new.sort_values(['filed','accession','line_no']).drop_duplicates(['accession','line_no']).reset_index(drop=True)
    new['line_no']=new.line_no.astype('int32')
    _bad=((new.price>=1e4)&~new.issuer_ticker.fillna('').str.upper().str.startswith('BRK'))|((new.price==new.shares)&(new.price>1))
    new['price_flag']=_bad.fillna(False).astype(bool);new['price_clean']=new.price.where(~new.price_flag)
    f=pq.ParquetFile(O);sch=f.schema_arrow;acc=pa.array(sorted(set(new.accession)))
    n=0;old={}
    with pq.ParquetWriter(O+'.part',sch) as w:
        for b in f.iter_batches(batch_size=200_000):
            t=pa.Table.from_batches([b],schema=sch);h=pc.is_in(t['accession'],value_set=acc)
            o=t.filter(h).select(['accession','available_at']);old.update(zip(o['accession'].to_pylist(),o['available_at'].to_pandas()));t=t.filter(pc.invert(h));n+=t.num_rows
            if t.num_rows:w.write_table(t,row_group_size=1_048_576)
        new['available_at']=stamp(new,old,pd.Timestamp.now('UTC'))
        w.write_table(pa.Table.from_pandas(new[[c for c in sch.names]],schema=sch,preserve_index=False))
    os.replace(O+'.part',O);return n+len(new)
def main():
    import pyarrow.parquet as pq,pyarrow.compute as pc
    m=pq.read_table(O,columns=['filed','src','accession'])
    src=m['src'].to_pylist() if 'src' in m.column_names else [None]*m.num_rows
    import numpy as np
    src=np.array(src,dtype=object);filed=m['filed'].to_pandas();acc=m['accession'].to_pandas()
    ed=filed[src=='edgar']
    start=START if ed.empty else max(START,ed.max()-pd.Timedelta(days=2))
    now=dt.datetime.now(NY);last=now.date()-dt.timedelta(1)
    while not is_open(last):last-=dt.timedelta(1)
    if now.hour>=9 and len(sys.argv)<2 and not ed.empty and ed.max().date()>=last:print('complete: filed max',ed.max().date());return
    if len(sys.argv)>1:start=max(start,pd.Timestamp(sys.argv[1]))
    end=pd.Timestamp(dt.date.today())
    ds=set(acc[(src!='edgar')|(filed<start)]);del m,src,filed,acc   # data-set filings, and filings already stored from an earlier day
    rows=[];nd=0;tot=None;seen=set();miss=[]
    for d in pd.date_range(start,end):
        if d.weekday()>=5:continue
        s=day(d)
        if not s:
            if d<end and is_open(d.date()):miss.append(str(d.date()))   # today's index does not exist yet
            continue
        todo=[(a,u) for a,(ty,u) in s.items() if a.replace('-','') and a not in ds and a not in seen]
        with ThreadPoolExecutor(4) as ex:
            for r in ex.map(lambda x:parse(x[0],x[1],d),todo):rows+=r;seen|={x['accession'] for x in r}
        nd+=1;print(d.date(),len(todo),len(rows),flush=True)
        if nd%10==0 and rows:
            tot=merge(fix(pd.DataFrame(rows)));rows=[]
    if rows:tot=merge(fix(pd.DataFrame(rows)))
    print('rows',tot,'filed max',pq.read_table(O,columns=['filed'])['filed'].to_pandas().max().date())
    # 2026-12-30: SEC posted the 12-29 index late and this job ended rc 0 without the day
    if miss:sys.exit('MISSING DAY (file written without it; the next run re-reads the last 2 days): no EDGAR daily index for '+', '.join(miss))
if __name__=="__main__":main()
