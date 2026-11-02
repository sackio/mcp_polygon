"""SEC XBRL companyfacts bulk -> refdata/sec_shares_float_pit.parquet.
Source: https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip (rebuilt nightly by SEC, ~1.3GB).
Concepts kept: dei:EntityCommonStockSharesOutstanding, dei:EntityPublicFloat, us-gaap:WeightedAverageNumberOfSharesOutstandingBasic,
 us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding, us-gaap:CommonStockSharesOutstanding.
Columns: cik,ticker_current,concept,unit,period_end,value,filed,form,fiscal_year,fiscal_period,accession,frame,available_at.
available_at = filed date 23:59 ET (acceptance TIME not in companyfacts; conservative end of filing day).
ticker_current = today's SEC ticker for the CIK (NOT point-in-time; join on cik for history).
Usage: sec_company_facts.py [zip_path]  (downloads to /tmp/sec if omitted; deletes the download)"""
import sys,os,io,json,zipfile,subprocess,requests,pandas as pd
from concurrent.futures import ProcessPoolExecutor
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_shares_float_pit.parquet'
KEEP={'dei':['EntityCommonStockSharesOutstanding','EntityPublicFloat'],
      'us-gaap':['WeightedAverageNumberOfSharesOutstandingBasic','WeightedAverageNumberOfDilutedSharesOutstanding','CommonStockSharesOutstanding']}
Z=None
def work(names):
    z=zipfile.ZipFile(Z);out=[]
    for n in names:
        try:j=json.loads(z.read(n))
        except Exception:continue
        if not isinstance(j,dict):continue
        cik=int(j.get('cik') or n[3:13]);f=j.get('facts',{})
        for tax,cs in KEEP.items():
            for c in cs:
                for unit,rows in f.get(tax,{}).get(c,{}).get('units',{}).items():
                    for r in rows:out.append((cik,f'{tax}:{c}',unit,r.get('end'),r.get('val'),r.get('filed'),r.get('form'),r.get('fy'),r.get('fp'),r.get('accn'),r.get('frame')))
    return out
if __name__=='__main__':
    Z=sys.argv[1] if len(sys.argv)>1 else None;own=False
    if Z is None:
        os.makedirs('/tmp/sec',exist_ok=True);Z='/tmp/sec/companyfacts.zip';own=True
        subprocess.run(['curl','-sS','-L','-A','ben@sack.io research','-o',Z,'https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip'],check=True)
    names=[n for n in zipfile.ZipFile(Z).namelist() if n.startswith('CIK')]
    ch=[names[i::32] for i in range(32)]
    with ProcessPoolExecutor(4,initializer=lambda:None) as p:res=[r for x in p.map(work,ch) for r in x]
    d=pd.DataFrame(res,columns=['cik','concept','unit','period_end','value','filed','form','fiscal_year','fiscal_period','accession','frame'])
    for c in('period_end','filed'):d[c]=pd.to_datetime(d[c])
    d['value']=pd.to_numeric(d.value,errors='coerce')
    t=requests.get('https://www.sec.gov/files/company_tickers.json',headers={'User-Agent':'ben@sack.io research'},timeout=60).json()
    m={int(v['cik_str']):v['ticker'] for v in t.values()};d.insert(1,'ticker_current',d.cik.map(m))
    d['available_at']=(d.filed+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
    d=d.drop_duplicates(['cik','concept','unit','period_end','accession','value']).sort_values(['cik','concept','filed']).reset_index(drop=True)
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    print('rows',len(d),'ciks',d.cik.nunique(),'filed',d.filed.min().date(),d.filed.max().date())
    if own:os.remove(Z)
