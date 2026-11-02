"""ff49_industry_daily: Ken French Data Library 49 industry portfolios, DAILY returns, 1926-07+ (thread-tradedesk-17 fl-elect-r8).
Source: https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/49_Industry_Portfolios_daily_CSV.zip (CRSP-based, refreshed ~monthly).
Output data/refdata/ff49_industry_daily.parquet, long: date, industry (French's short name, e.g. 'Agric','Banks'), ret_vw, ret_ew
(DECIMAL returns, i.e. the file's percent / 100; -99.99/-999 missing -> NaN). Trap: not point-in-time - French re-forms portfolios each
June and CRSP revisions rewrite history on every release; industries with no firms early on (e.g. Softw, Gold) are NaN, not 0."""
import io,zipfile,os,requests,pandas as pd,numpy as np
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ff49_industry_daily.parquet'
z=zipfile.ZipFile(io.BytesIO(requests.get('https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/49_Industry_Portfolios_daily_CSV.zip',headers={'User-Agent':'ben@sack.io research'},timeout=120).content))
t=z.read(z.namelist()[0]).decode('latin1').splitlines()
def section(title):
    i=next(k for k,l in enumerate(t) if title in l)+1;j=i+1
    while j<len(t) and t[j].strip():j+=1
    d=pd.read_csv(io.StringIO('\n'.join(t[i:j])),index_col=0);d.index=pd.to_datetime(d.index.astype(str).str.strip(),format='%Y%m%d')
    d.columns=d.columns.str.strip();d=d.where(d>-99)/100
    return d.stack(future_stack=True).rename_axis(['date','industry'])
d=pd.concat([section('Value Weighted Returns -- Daily').rename('ret_vw'),section('Equal Weighted Returns -- Daily').rename('ret_ew')],axis=1).reset_index()
d['date']=d.date.dt.date.astype(str)
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('rows',len(d),'dates',d.date.nunique(),d.date.min(),d.date.max(),'industries',d.industry.nunique())
