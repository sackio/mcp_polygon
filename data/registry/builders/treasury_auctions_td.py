"""apis treasury-auctions (TreasuryDirect) -> refdata/treasury_auction_results.parquet + refdata/treasury_auction_announcements.parquet. Append-only vintages (captured_at).
RESULTS: one row per (cusip, auctionDate, result-content hash); a revised result is its own row. available_at: where resultsUpdatedAt is a genuine same-day stamp
(date == auctionDate, i.e. captured live-style) = resultsUpdatedAt; otherwise (history: apis shows TreasuryDirect file-refresh dates e.g. 2024 for a 2003 auction) =
auctionDate + closing time (closingTimeCompetitive, default 13:00 ET) + 5 min, available_at_basis='inferred_close'. Never use results_updated_at_raw as PIT for old rows.
ANNOUNCEMENTS: one row per (cusip, auctionDate, offeringAmount): announcement fields only; available_at = announcementDate 11:00 ET INFERRED (date-only field);
upcoming (status 'announced') rows seen live also carry captured_at (first seen). Backfill monthly windows from 1980-01; nightly: last 45 days + upcoming."""
import os,re,sys,time,hashlib,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';RP=R+'treasury_auction_results.parquet';AP=R+'treasury_auction_announcements.parquet'
U='http://192.168.1.168:8091/treasury-auctions/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
H={'X-RapidAPI-Proxy-Secret':v}
def pull(a,b,up=False):
    for k in range(3):
        try:
            r=requests.post(U,headers=H,json={'dateFrom':str(a.date()),'dateTo':str(b.date()),'includeUpcoming':up,'maxItems':500},timeout=290)
            if r.status_code==200:
                j=r.json()
                if j.get('truncated'):print('TRUNC',a.date(),b.date(),flush=True)
                return j.get('items',[])
        except Exception:pass
        time.sleep(5*(k+1))
    print('FAIL',a.date(),b.date(),flush=True);return None
def et(s,h=0,m=0):return (s+pd.Timedelta(hours=h,minutes=m)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
ANN=['cusip','securityType','term','originalTerm','reopening','announcementDate','auctionDate','issueDate','maturityDate','closingTimeCompetitive','offeringAmount','couponRate']
def build(rows):
    d=pd.DataFrame(rows)
    if d.empty:return None,None
    for c in d.columns:
        if d[c].map(lambda x:isinstance(x,(list,dict))).any():d[c]=d[c].map(lambda x:str(x) if isinstance(x,(list,dict)) else x)
    d['auctionDate']=pd.to_datetime(d.auctionDate);d['announcementDate']=pd.to_datetime(d.announcementDate)
    cap=pd.Timestamp.now('UTC')
    a=d[[c for c in ANN if c in d]].copy()
    a['status_seen']=d.status;a['available_at']=et(a.announcementDate,11,0);a['captured_at']=cap
    a['row_key']=a.cusip.astype(str)+'|'+a.auctionDate.dt.strftime('%F')+'|'+a.offeringAmount.astype(str)
    r=d[d.status=='results'].copy()
    ru=pd.to_datetime(r.resultsUpdatedAt,utc=True,errors='coerce')
    live=ru.dt.tz_convert('America/New_York').dt.normalize().dt.tz_localize(None)==r.auctionDate
    ct=pd.to_datetime(r.closingTimeCompetitive.where(r.closingTimeCompetitive.astype(str).str.len()>0,'01:00 PM'),format='%I:%M %p',errors='coerce')
    inf=et(r.auctionDate,0,0)+pd.to_timedelta(ct.dt.hour.fillna(13)*60+ct.dt.minute.fillna(0)+5,unit='m')
    r['available_at']=ru.where(live,inf);r['available_at_basis']=live.map({True:'resultsUpdatedAt',False:'inferred_close'})
    r=r.rename(columns={'resultsUpdatedAt':'results_updated_at_raw'});r['captured_at']=cap
    vc=[c for c in r.columns if c not in('available_at','available_at_basis','captured_at','results_updated_at_raw','status')]
    r['content_hash']=r[vc].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.md5(s.encode()).hexdigest()[:12])
    r['row_key']=r.cusip.astype(str)+'|'+r.auctionDate.dt.strftime('%F')+'|'+r.content_hash
    return a,r
def merge(path,new):
    if new is None or new.empty:return None
    new=new.drop_duplicates('row_key')
    if os.path.exists(path):
        o=pd.read_parquet(path);new=new[~new.row_key.isin(set(o.row_key))];new=pd.concat([o,new],ignore_index=True)
    new=new.sort_values(['auctionDate','cusip','captured_at']).reset_index(drop=True);new.to_parquet(path+'.part',index=False);os.replace(path+'.part',path);return new
today=pd.Timestamp.today().normalize();first=not os.path.exists(RP)
wins=[];a=pd.Timestamp('1980-01-01') if first else today-pd.Timedelta(days=45)
while a<=today:
    b=min(a+pd.offsets.MonthBegin(1)-pd.Timedelta(days=1),today) if first else today+pd.Timedelta(days=60)
    wins.append((a,b));a=b+pd.Timedelta(days=1)
rows=[];n=0;ra=rr=None
for a,b in wins:
    it=pull(a,b,up=(b>=today));rows+=it or []
    n+=1
    if n%24==0 and rows:
        x,y=build(rows);ra=merge(AP,x);rr=merge(RP,y);rows=[];print('ckpt',a.date(),flush=True)
x,y=build(rows);ra=merge(AP,x);rr=merge(RP,y)
print('treasury_auctions_td results',None if rr is None else len(rr),'ann',None if ra is None else len(ra))
