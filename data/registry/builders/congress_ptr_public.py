#!/usr/bin/env python3
"""congress_ptr_public_v1: when each Congress PTR filing became PUBLIC -> data/refdata/congress_ptr_public_v1.parquet.
One row per filingId (union of congress_trades_v2 + congress_filings_scanned; same keys as congress_ptr_firstseen).
Columns: filingId, chamber, member, filedDate, reportUrl, pdf_last_modified (House only, HTTP Last-Modified of the PDF, UTC),
         first_seen_at (measured, congress_ptr_firstseen seed==False only), rule_at, available_at, basis.

Rules (measured 2026-11-21 on the 42 non-seed House filings first-seen 10-23..11-19):
  House: the Clerk's search listing publishes once per weekday between 09:00 and 09:15 ET (federal holidays included: 11-11 published).
         42/42 filings appeared at the first weekday 09:15 ET poll whose 09:00 ET is after the PDF's Last-Modified.
         rule_at = that weekday 09:15 ET. Last-Modified is preserved back to 2014 (spot-checked 2 filings per year, 0-2 days from filedDate).
  Senate / any row without Last-Modified: filedDate is date-only -> rule_at = 09:30 ET on the next weekday that is not a US federal holiday.
  available_at = first_seen_at where measured (seed==False), else rule_at. basis says which.
Incremental: Last-Modified is cached in the output; only new filingIds are probed (HEAD, 4 threads). Last line starts 'congress_ptr_public'."""
import os,sys,datetime as dt,requests,pandas as pd
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from pandas.tseries.holiday import USFederalHolidayCalendar
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';OUT=R+'congress_ptr_public_v1.parquet'
ET='America/New_York'
c=['filingId','chamber','member','filedDate','reportUrl']
u=pd.concat([pd.read_parquet(R+'congress_trades_v2.parquet',columns=c),pd.read_parquet(R+'congress_filings_scanned.parquet',columns=c)])
u=u.sort_values('filedDate').drop_duplicates('filingId',keep='first').reset_index(drop=True)
old=pd.read_parquet(OUT) if os.path.exists(OUT) else None
lm=dict(zip(old.filingId,old.pdf_last_modified)) if old is not None else {}
todo=[(i,r) for i,r in zip(u.filingId,u.reportUrl) if i not in lm and isinstance(r,str) and r.endswith('.pdf')]
S=requests.Session();S.headers['User-Agent']='Mozilla/5.0 research-script'
def head(a):
    i,url=a
    for _ in range(3):
        try:
            x=S.head(url,timeout=30)
            if x.status_code==200 and x.headers.get('Last-Modified'): return i,parsedate_to_datetime(x.headers['Last-Modified'])
            if x.status_code==404: return i,None
        except requests.RequestException: pass
    return i,'ERR'
with ThreadPoolExecutor(4) as ex: got=list(ex.map(head,todo))
err=[i for i,v in got if v=='ERR']
lm.update({i:v for i,v in got if v!='ERR'})
if len(err)>max(20,len(todo)//20): raise SystemExit(f'congress_ptr_public: {len(err)}/{len(todo)} HEAD errors; not written')
u['pdf_last_modified']=pd.to_datetime(u.filingId.map(lm),utc=True)
fs=pd.read_parquet(R+'congress_ptr_firstseen.parquet');fs=fs[~fs.seed]
u['first_seen_at']=pd.to_datetime(u.filingId.map(dict(zip(fs.filingId,fs.first_seen_at))),utc=True)
hol=set(USFederalHolidayCalendar().holidays('2012-01-01','2030-12-31').date)
def house_rule(t):
    e=t.tz_convert(ET);d=e.date()
    if e.weekday()>=5 or e.hour>=9: d+=dt.timedelta(days=1)
    while d.weekday()>=5: d+=dt.timedelta(days=1)
    return pd.Timestamp(dt.datetime(d.year,d.month,d.day,9,15),tz=ET).tz_convert('UTC')
def date_rule(fd):
    d=fd.date()+dt.timedelta(days=1)
    while d.weekday()>=5 or d in hol: d+=dt.timedelta(days=1)
    return pd.Timestamp(dt.datetime(d.year,d.month,d.day,9,30),tz=ET).tz_convert('UTC')
hm=u.pdf_last_modified.notna()
u['rule_at']=pd.NaT;u['rule_at']=pd.to_datetime(u['rule_at'],utc=True)
u.loc[hm,'rule_at']=u.loc[hm,'pdf_last_modified'].map(house_rule)
u.loc[~hm,'rule_at']=u.loc[~hm,'filedDate'].map(date_rule)
u['basis']='date_next_weekday_0930';u.loc[hm,'basis']='house_lm_next_listing_0915'
ms=u.first_seen_at.notna();u['available_at']=u.rule_at.where(~ms,u.first_seen_at);u.loc[ms,'basis']='firstseen_measured'
if old is not None and len(u)<len(old): raise SystemExit(f'congress_ptr_public: {len(u)} rows < existing {len(old)}; not written')
u.to_parquet(OUT+'.part',index=False);os.replace(OUT+'.part',OUT)
chk=u[ms&hm];bad=(chk.first_seen_at<chk.rule_at)|(chk.first_seen_at>chk.rule_at+pd.Timedelta(minutes=30))
print(f'congress_ptr_public {len(u)} filings probed {len(todo)} err {len(err)} basis {u.basis.value_counts().to_dict()} house_rule_vs_measured {int((~bad).sum())}/{len(chk)}')
