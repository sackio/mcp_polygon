"""FINRA Reg SHO daily short volume (whole US market) + SEC fails-to-deliver -> refdata parquet.
short volume: cdn.finra.org/equity/regsho/daily; >=2018-08-01 CNMS consolidated (has exempt); earlier = sum of FNSQ+FNYX+FORF
 (exempt NULL: older files carry no ShortExemptVolume). 403 = no file (holiday). Incremental: appends dates > max(date).
available_at = date 18:00 America/New_York (FINRA posts by 6pm ET same day; INFERRED from FINRA's published schedule, not measured per-file).
FTD: sec.gov/files/data/fails-deliver-data/ (2017-06+) or .../frequently-requested-foia-document-fails-deliver-data/ (older) cnsfails{YYYYMM}{a|b}.zip, a=1st-15th b=16th-eom settlement dates.
available_at(FTD) = the zip's HTTP Last-Modified (fallback: fetch time) from 12-06 (massive/p8i, reviewer b9eb1cd3). Files fetched before
 12-06 carry period end + 15 days 00:00 UTC, which was EARLY on all 11 files measured 2026-06a..2026-11a (posted 12 h to 41 days later).
Usage: finra_shortvol_ftd.py [sv|ftd|all]"""
import io,os,sys,zipfile,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SV=D+'finra_short_volume_daily.parquet';FT=D+'sec_ftd_semimonthly.parquet'
S=requests.Session();S.headers['User-Agent']='ben@sack.io research'
import time
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
def _max(path,col):   # max from row-group statistics: no full read (whole-file pandas reads peaked 5847MB, 11-17)
    f=pq.ParquetFile(path);i=f.schema_arrow.get_field_index(col);m=None
    for g in range(f.metadata.num_row_groups):
        st=f.metadata.row_group(g).column(i).statistics
        v=st.max if st is not None and st.has_min_max else pc.max(f.read_row_group(g,columns=[col])[col]).as_py()
        m=v if m is None or (v is not None and v>m) else m
    return pd.Timestamp(m)
def _append(path,n):  # stream old row groups into a new file, then the new rows cast to the old schema; atomic replace
    f=pq.ParquetFile(path);sch=f.schema_arrow
    t=pa.Table.from_pandas(n[sch.names],schema=sch,preserve_index=False)
    with pq.ParquetWriter(path+'.part',sch) as w:
        for b in f.iter_batches(batch_size=1_000_000):w.write_batch(b)
        w.write_table(t)
    os.replace(path+'.part',path);return f.metadata.num_rows+len(t)
LM={}   # url -> HTTP Last-Modified of the 200 response (FTD available_at)
def get(u):
    sec='sec.gov' in u
    for i in range(4):
        try:
            r=S.get(u,timeout=40)
            if r.status_code==200:LM[u]=r.headers.get('Last-Modified');return r.content
            if r.status_code==404 or (r.status_code==403 and not sec):return None
            if sec:time.sleep(5*(i+1))   # SEC throttles with 403
        except Exception:time.sleep(2)
    return None
def sv_day(d):
    s=d.strftime('%Y%m%d');B='https://cdn.finra.org/equity/regsho/daily/'
    fs=['CNMS'] if d>=dt.date(2018,8,1) else ['FNSQ','FNYX','FORF']
    out=[]
    for f in fs:
        c=get(f'{B}{f}shvol{s}.txt')
        if c is None:continue
        x=pd.read_csv(io.BytesIO(c),sep='|',dtype={'Symbol':str})
        if str(x.columns[0]).strip().isdigit():  # headerless file (e.g. 2010-11-22)
            x=pd.read_csv(io.BytesIO(c),sep='|',header=None,dtype={1:str});nc=x.shape[1]
            x.columns=(['Date','Symbol','ShortVolume','ShortExemptVolume','TotalVolume','Market'] if nc==6 else ['Date','Symbol','ShortVolume','TotalVolume','Market'])[:nc]
        x.columns=[str(c).strip() for c in x.columns]
        if 'Date' not in x or 'Symbol' not in x:
            print('skip malformed',f,s,list(x.columns)[:4],flush=True);continue
        x=x[x.Date.astype(str).str.fullmatch(r'\d{8}')]
        if 'ShortExemptVolume' not in x:x['ShortExemptVolume']=float('nan')
        out.append(x[['Symbol','ShortVolume','ShortExemptVolume','TotalVolume']])
    if not out:return None
    x=pd.concat(out).groupby('Symbol',as_index=False).sum(min_count=1)
    x.insert(0,'date',pd.Timestamp(d));return x
def do_sv():
    old=os.path.exists(SV)
    start=dt.date(2009,8,3) if not old else (_max(SV,'date')+pd.Timedelta(days=1)).date()
    days=[d.date() for d in pd.bdate_range(start,dt.date.today())]
    with ThreadPoolExecutor(6) as p:r=[x for x in p.map(sv_day,days) if x is not None]
    if not r:print('sv: no new days');return
    n=pd.concat(r,ignore_index=True).rename(columns={'Symbol':'ticker','ShortVolume':'short_volume','ShortExemptVolume':'exempt','TotalVolume':'total_volume'})
    n['available_at']=(n.date+pd.Timedelta(hours=18)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    for c in('short_volume','exempt','total_volume'):n[c]=n[c].astype('float64')
    if old:tot=_append(SV,n)
    else:n.to_parquet(SV+'.part',index=False);os.replace(SV+'.part',SV);tot=len(n)
    print('sv rows',tot,'new dates',n.date.nunique(),'max',n.date.max().date())
def do_ftd():
    old=os.path.exists(FT)
    have=set(pc.unique(pq.read_table(FT,columns=['file'])['file']).to_pylist()) if old else set()
    names=[];m=pd.Timestamp(2009,8,1)
    while m<=pd.Timestamp.today():
        for h in 'ab':names.append(f'cnsfails{m:%Y%m}{h}')
        m+=pd.offsets.MonthBegin(1)
    names=[n for n in names if n not in have]
    def one(n):
        us=[f'https://www.sec.gov/files/data/fails-deliver-data/{n}.zip',f'https://www.sec.gov/files/data/frequently-requested-foia-document-fails-deliver-data/{n}.zip']
        c=get(us[0]) or get(us[1])
        if c is None:return None
        lm=LM.get(us[0]) or LM.get(us[1])
        av=pd.Timestamp(lm).tz_convert('UTC') if lm else pd.Timestamp.now(tz='UTC')   # posted time; a re-post is later = late, never early
        z=zipfile.ZipFile(io.BytesIO(c));b=z.read(z.namelist()[0])
        x=pd.read_csv(io.BytesIO(b),sep='|',dtype=str,encoding='latin1',on_bad_lines='skip')
        x.columns=['settlement_date','cusip','ticker','quantity','description','price'];x=x[x.settlement_date.str.fullmatch(r'\d{8}',na=False)]
        x['settlement_date']=pd.to_datetime(x.settlement_date);x['quantity']=pd.to_numeric(x.quantity,errors='coerce');x['price']=pd.to_numeric(x.price,errors='coerce')
        y,mo,h=int(n[8:12]),int(n[12:14]),n[14]
        end=pd.Timestamp(y,mo,15) if h=='a' else pd.Timestamp(y,mo,1)+pd.offsets.MonthEnd(0)
        x['available_at']=av;x['file']=n;return x
    r=[]
    for n in names:
        x=one(n);time.sleep(0.25)
        if x is not None:r.append(x)
    if not r:print('ftd: nothing new');return
    n=pd.concat(r,ignore_index=True)
    if old:tot=_append(FT,n)
    else:n.to_parquet(FT+'.part',index=False);os.replace(FT+'.part',FT);tot=len(n)
    print('ftd rows',tot,'new files',sorted(n.file.unique()),'max',n.settlement_date.max().date())
w=sys.argv[1] if len(sys.argv)>1 else 'all'
if w in('sv','all'):do_sv()
if w in('ftd','all'):do_ftd()
