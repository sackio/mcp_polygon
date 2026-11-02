"""SEC Form 13F data sets (bulk quarterly/rolling zips, 2013q2+) -> refdata/sec_13f_holdings/<zipname>.parquet (one file per SEC zip).
Link list scraped from https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets. Existing files are skipped except the newest 2 (re-pulled).
Columns: accession,manager_cik,manager_name,submission_type,filed,period_of_report,issuer,title_class,cusip,value_usd,shares,share_type,put_call,discretion,available_at.
value_usd: raw VALUE x1000 for filings made before 2023-01-03 (SEC switched from thousands to dollars for filings from that date; INFERRED rule, spot check large holders).
available_at = FILING_DATE 23:59 ET (no acceptance time in data set; conservative). Includes 13F-HR and 13F-HR/A; amendments are separate rows (dedupe on accession)."""
import io,os,re,zipfile,time,requests,pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_13f_holdings/';os.makedirs(D,exist_ok=True)
H={'User-Agent':'ben@sack.io research'}
pg=requests.get('https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets',headers=H,timeout=60).text
links=sorted(set(re.findall(r'href="([^"]*form13f\.zip)"',pg)))
def key(u):
    n=os.path.basename(u)
    m=re.match(r'(\d{4})q(\d)',n)
    if m:return (int(m[1]),int(m[2])*3)
    m=re.match(r'\d{2}[a-z]{3}(\d{4})-\d{2}([a-z]{3})(\d{4})',n)
    mo={x:i+1 for i,x in enumerate('jan feb mar apr may jun jul aug sep oct nov dec'.split())}
    return (int(m[3]),mo[m[2]])
links.sort(key=key);new=set(links[-2:])
def tsv(z,n,cols=None):
    n=next(x for x in z.namelist() if x.endswith('/'+n) or x==n)
    return pd.read_csv(z.open(n),sep='\t',dtype=str,usecols=cols,on_bad_lines='skip',encoding='latin1')
for u in links:
    n=os.path.basename(u).replace('.zip','');o=D+n+'.parquet'
    if os.path.exists(o) and u not in new:continue
    for i in range(4):
        r=requests.get('https://www.sec.gov'+u,headers=H,timeout=300)
        if r.status_code==200:break
        time.sleep(5*(i+1))
    else:print('fail',u,r.status_code);continue
    z=zipfile.ZipFile(io.BytesIO(r.content))
    s=tsv(z,'SUBMISSION.tsv',['ACCESSION_NUMBER','FILING_DATE','SUBMISSIONTYPE','CIK','PERIODOFREPORT'])
    c=tsv(z,'COVERPAGE.tsv',['ACCESSION_NUMBER','FILINGMANAGER_NAME'])
    t=tsv(z,'INFOTABLE.tsv',['ACCESSION_NUMBER','NAMEOFISSUER','TITLEOFCLASS','CUSIP','VALUE','SSHPRNAMT','SSHPRNAMTTYPE','PUTCALL','INVESTMENTDISCRETION'])
    d=t.merge(s,on='ACCESSION_NUMBER').merge(c,on='ACCESSION_NUMBER',how='left')
    d=d.rename(columns={'ACCESSION_NUMBER':'accession','CIK':'manager_cik','FILINGMANAGER_NAME':'manager_name','SUBMISSIONTYPE':'submission_type','NAMEOFISSUER':'issuer','TITLEOFCLASS':'title_class','CUSIP':'cusip','SSHPRNAMT':'shares','SSHPRNAMTTYPE':'share_type','PUTCALL':'put_call','INVESTMENTDISCRETION':'discretion'})
    d['filed']=pd.to_datetime(d.FILING_DATE,format='%d-%b-%Y',errors='coerce');d['period_of_report']=pd.to_datetime(d.PERIODOFREPORT,format='%d-%b-%Y',errors='coerce')
    v=pd.to_numeric(d.VALUE,errors='coerce');d['value_usd']=v.where(d.filed>=pd.Timestamp('2023-01-03'),v*1000)
    d['shares']=pd.to_numeric(d.shares,errors='coerce');d['manager_cik']=pd.to_numeric(d.manager_cik,errors='coerce')
    d['available_at']=(d.filed+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d=d[['accession','manager_cik','manager_name','submission_type','filed','period_of_report','issuer','title_class','cusip','value_usd','shares','share_type','put_call','discretion','available_at']]
    d.to_parquet(o+'.part',index=False);os.replace(o+'.part',o);print(n,len(d),flush=True)
    time.sleep(0.5)
