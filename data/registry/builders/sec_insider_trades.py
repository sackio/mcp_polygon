"""SEC Insider Transactions Data Sets (Form 3/4/5 quarterly bulk, 2006q1+) -> refdata/sec_insider_nonderiv.parquet.
Non-derivative transactions only (TRANS_*). One row per transaction x first reporting owner (RPTOWNER ordered as filed; multi-owner filings carry owner_n).
Columns: accession,filed,available_at,doc_type,period_of_report,issuer_cik,issuer_ticker,owner_cik,owner_name,relationship,owner_title,trans_date,code,
 acquired_disposed,shares,price,shares_owned_after,direct_indirect,aff_10b5_1,security_title,line_no (position of the transaction in the filing's non-derivative table, from 1).
available_at = FILING_DATE 23:59 America/New_York (data set has no acceptance time; conservative end of filing day).
Incremental: re-reads the latest 2 quarters each run. 404 quarters are skipped (SEC publishes ~ a month after quarter end; some quarters can be missing)."""
import io,os,zipfile,requests,pandas as pd,datetime as dt
sys_=__import__('sys');sys_.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _edgar_calendar import open_on_or_after
_open=lambda s:s.map({x:pd.Timestamp(open_on_or_after(x.date())) for x in pd.DatetimeIndex(s.dropna().unique())})   # EDGAR dated held filings on closed days until 2019
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_insider_nonderiv.parquet'
H={'User-Agent':'ben@sack.io research'}
def quarters():
    t=pd.Timestamp.today();q=[]
    for y in range(2006,t.year+1):
        for k in range(1,5):
            if pd.Timestamp(y,3*k-2,1)<=t:q.append(f'{y}q{k}')
    return q
def get(q):
    for i in range(4):
        r=requests.get(f'https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/{q}_form345.zip',headers=H,timeout=180)
        if r.status_code==200:return r.content
        if r.status_code==404:return None
        import time;time.sleep(5*(i+1))
    return None
def parse(c):
    z=zipfile.ZipFile(io.BytesIO(c))
    rd=lambda n,cols:pd.read_csv(z.open(n),sep='\t',dtype=str,usecols=cols,on_bad_lines='skip',encoding='latin1')
    s=pd.read_csv(z.open('SUBMISSION.tsv'),sep='\t',dtype=str,on_bad_lines='skip',encoding='latin1')
    if 'AFF10B5ONE' not in s:s['AFF10B5ONE']=None
    s=s[['ACCESSION_NUMBER','FILING_DATE','PERIOD_OF_REPORT','DOCUMENT_TYPE','ISSUERCIK','ISSUERTRADINGSYMBOL','AFF10B5ONE']]
    s=s[s.DOCUMENT_TYPE.isin(['4','4/A'])]
    o=rd('REPORTINGOWNER.tsv',['ACCESSION_NUMBER','RPTOWNERCIK','RPTOWNERNAME','RPTOWNER_RELATIONSHIP','RPTOWNER_TITLE']).drop_duplicates('ACCESSION_NUMBER')
    t=rd('NONDERIV_TRANS.tsv',['ACCESSION_NUMBER','SECURITY_TITLE','TRANS_DATE','TRANS_CODE','TRANS_SHARES','TRANS_PRICEPERSHARE','TRANS_ACQUIRED_DISP_CD','SHRS_OWND_FOLWNG_TRANS','DIRECT_INDIRECT_OWNERSHIP'])
    t['line_no']=(t.groupby('ACCESSION_NUMBER').cumcount()+1).astype('int32')
    d=t.merge(s,on='ACCESSION_NUMBER').merge(o,on='ACCESSION_NUMBER',how='left')
    return d
def other_order(old,d):
    """Filings held from EDGAR's own pages whose lots the data set lists in another order or number: they keep the EDGAR rows, because
    line_no is part of the store's key (quantum-reviewer 695a8d33)."""
    if 'src' not in old:return set()
    e=old[old.src.eq('edgar')&old.accession.isin(d.accession)];n=d[d.accession.isin(e.accession)];V=['shares','price','code']
    m=e[['accession','line_no']+V].merge(n[['accession','line_no']+V],on=['accession','line_no'],how='outer',suffixes=('','_n'),indicator=True)
    ok=m._merge.eq('both')
    for c in V:ok&=m[c].eq(m[c+'_n'])|(m[c].isna()&m[c+'_n'].isna())
    bad=set(m.accession[~ok]);print('filings held from EDGAR',e.accession.nunique(),'kept as EDGAR lists them',len(bad),sorted(bad)[:5]);return bad
def keep_late(old,d):
    """The later of the held stamp and the filing-date rule: a filing the daily tail wrote late (from 2026-12-30) must not move back."""
    h=pd.to_datetime(d.accession.map(old.groupby('accession').available_at.max()),utc=True).astype(d.available_at.dtype)
    return h.where(h>d.available_at,d.available_at)
def main():
    old=pd.read_parquet(O) if os.path.exists(O) else None
    qs=quarters()
    if old is not None:
        cut=pd.Timestamp(old.filed.max()).to_period('Q');qs=[q for q in qs if pd.Period(q.replace('q','Q'),'Q')>=cut-1]
    parts=[]
    for q in qs:
        c=get(q)
        if c is None:print('skip',q);continue
        parts.append(parse(c));print(q,len(parts[-1]),flush=True)
    if not parts:print('nothing');return
    d=pd.concat(parts,ignore_index=True)
    d=d.rename(columns={'ACCESSION_NUMBER':'accession','FILING_DATE':'filed','PERIOD_OF_REPORT':'period_of_report','DOCUMENT_TYPE':'doc_type','ISSUERCIK':'issuer_cik','ISSUERTRADINGSYMBOL':'issuer_ticker','RPTOWNERCIK':'owner_cik','RPTOWNERNAME':'owner_name','RPTOWNER_RELATIONSHIP':'relationship','RPTOWNER_TITLE':'owner_title','TRANS_DATE':'trans_date','TRANS_CODE':'code','TRANS_ACQUIRED_DISP_CD':'acquired_disposed','TRANS_SHARES':'shares','TRANS_PRICEPERSHARE':'price','SHRS_OWND_FOLWNG_TRANS':'shares_owned_after','DIRECT_INDIRECT_OWNERSHIP':'direct_indirect','AFF10B5ONE':'aff_10b5_1','SECURITY_TITLE':'security_title'})
    for c in('filed','period_of_report','trans_date'):d[c]=pd.to_datetime(d[c],format='%d-%b-%Y',errors='coerce')
    for c in('shares','price','shares_owned_after'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=(_open(d.filed)+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['issuer_cik']=pd.to_numeric(d.issuer_cik,errors='coerce');d['owner_cik']=pd.to_numeric(d.owner_cik,errors='coerce')
    if old is not None:d=d[~d.accession.isin(other_order(old,d))]
    if old is not None:d['available_at']=keep_late(old,d)
    if old is not None:d=pd.concat([old[~old.accession.isin(set(d.accession))],d],ignore_index=True)
    d=d.sort_values(['filed','accession','line_no']).reset_index(drop=True)
    # price_clean/price_flag: as-filed price is often the share count or a dollar total (filer error)
    _bad=((d.price>=1e4)&~d.issuer_ticker.fillna('').str.upper().str.startswith('BRK'))|((d.price==d.shares)&(d.price>1))
    d['price_flag']=_bad.fillna(False).astype(bool);d['price_clean']=d.price.where(~d.price_flag)
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    print('rows',len(d),'filed',d.filed.min().date(),d.filed.max().date())
if __name__=="__main__":main()
