"""FINRA Reg SHO daily short volume (whole US market) + SEC fails-to-deliver -> refdata parquet.
short volume: cdn.finra.org/equity/regsho/daily; >=2018-08-01 CNMS consolidated (has exempt); earlier = sum of FNSQ+FNYX+FORF
 (exempt NULL: older files carry no ShortExemptVolume). 403 = no file (holiday). Incremental: appends dates > max(date).
available_at = date 18:00 America/New_York (FINRA posts by 6pm ET same day; INFERRED from FINRA's published schedule, not measured per-file).
FTD: sec.gov/files/data/fails-deliver-data/ (2017-06+) or .../frequently-requested-foia-document-fails-deliver-data/ (older) cnsfails{YYYYMM}{a|b}.zip, a=1st-15th b=16th-eom settlement dates.
available_at(FTD) = period end + 15 calendar days (CONSERVATIVE ESTIMATE; SEC publishes ~ 1-2 weeks after period end, no per-file stamp).
Usage: finra_shortvol_ftd.py [sv|ftd|all]"""
import io,os,sys,zipfile,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
SV=D+'finra_short_volume_daily.parquet';FT=D+'sec_ftd_semimonthly.parquet'
S=requests.Session();S.headers['User-Agent']='ben@sack.io research'
import time
def get(u):
    sec='sec.gov' in u
    for i in range(4):
        try:
            r=S.get(u,timeout=40)
            if r.status_code==200:return r.content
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
    old=pd.read_parquet(SV) if os.path.exists(SV) else None
    start=dt.date(2009,8,3) if old is None else (old.date.max()+pd.Timedelta(days=1)).date()
    days=[d.date() for d in pd.bdate_range(start,dt.date.today())]
    with ThreadPoolExecutor(6) as p:r=[x for x in p.map(sv_day,days) if x is not None]
    if not r:print('sv: no new days');return
    n=pd.concat(r,ignore_index=True).rename(columns={'Symbol':'ticker','ShortVolume':'short_volume','ShortExemptVolume':'exempt','TotalVolume':'total_volume'})
    n['available_at']=(n.date+pd.Timedelta(hours=18)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    for c in('short_volume','exempt','total_volume'):n[c]=n[c].astype('float64')
    if old is not None:n=pd.concat([old,n],ignore_index=True)
    n.to_parquet(SV+'.part',index=False);os.replace(SV+'.part',SV)
    print('sv rows',len(n),'dates',n.date.nunique(),'max',n.date.max().date())
def do_ftd():
    old=pd.read_parquet(FT) if os.path.exists(FT) else None
    have=set(old.file.unique()) if old is not None else set()
    names=[];m=pd.Timestamp(2009,8,1)
    while m<=pd.Timestamp.today():
        for h in 'ab':names.append(f'cnsfails{m:%Y%m}{h}')
        m+=pd.offsets.MonthBegin(1)
    names=[n for n in names if n not in have]
    def one(n):
        c=get(f'https://www.sec.gov/files/data/fails-deliver-data/{n}.zip') or get(f'https://www.sec.gov/files/data/frequently-requested-foia-document-fails-deliver-data/{n}.zip')
        if c is None:return None
        z=zipfile.ZipFile(io.BytesIO(c));b=z.read(z.namelist()[0])
        x=pd.read_csv(io.BytesIO(b),sep='|',dtype=str,encoding='latin1',on_bad_lines='skip')
        x.columns=['settlement_date','cusip','ticker','quantity','description','price'];x=x[x.settlement_date.str.fullmatch(r'\d{8}',na=False)]
        x['settlement_date']=pd.to_datetime(x.settlement_date);x['quantity']=pd.to_numeric(x.quantity,errors='coerce');x['price']=pd.to_numeric(x.price,errors='coerce')
        y,mo,h=int(n[8:12]),int(n[12:14]),n[14]
        end=pd.Timestamp(y,mo,15) if h=='a' else pd.Timestamp(y,mo,1)+pd.offsets.MonthEnd(0)
        x['available_at']=(end+pd.Timedelta(days=15)).tz_localize('UTC');x['file']=n;return x
    r=[]
    for n in names:
        x=one(n);time.sleep(0.25)
        if x is not None:r.append(x)
    if not r:print('ftd: nothing new');return
    n=pd.concat(r,ignore_index=True)
    if old is not None:n=pd.concat([old,n],ignore_index=True)
    n.to_parquet(FT+'.part',index=False);os.replace(FT+'.part',FT)
    print('ftd rows',len(n),'files',n.file.nunique(),'range',n.settlement_date.min().date(),n.settlement_date.max().date())
w=sys.argv[1] if len(sys.argv)>1 else 'all'
if w in('sv','all'):do_sv()
if w in('ftd','all'):do_ftd()
