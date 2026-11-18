"""SEC XBRL companyfacts bulk -> refdata/sec_shares_float_pit.parquet.
Source: https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip (rebuilt nightly by SEC, ~1.3GB).
Concepts kept: dei:EntityCommonStockSharesOutstanding, dei:EntityPublicFloat, us-gaap:WeightedAverageNumberOfSharesOutstandingBasic,
 us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding, us-gaap:CommonStockSharesOutstanding.
Columns: cik,ticker_current,concept,unit,period_end,value,filed,form,fiscal_year,fiscal_period,accession,frame,available_at.
available_at = filed date 23:59 ET (acceptance TIME not in companyfacts; conservative end of filing day).
ticker_current = today's SEC ticker for the CIK (NOT point-in-time; join on cik for history).
ticker = the cik's ticker as listed at filing time (month-end ticker_snapshots_monthend at/before filed, else newest daily
  cik_ticker_snapshot before it); null when no listing then. PIT-safe; ticker_current is not.
available_at (2026-11-18) = EDGAR acceptance time (sec_fsds_pit.accepted, ET) when the accession is in FSDS, else filed 23:59 ET;
  avail_basis says which ('acceptance' | 'filed_2359').
Re-enrich an existing output without re-downloading: sec_company_facts.py --enrich
Usage: sec_company_facts.py [zip_path]  (downloads to /tmp/sec if omitted; deletes the download)"""
import sys,os,io,json,zipfile,subprocess,requests,pandas as pd
from concurrent.futures import ProcessPoolExecutor
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_shares_float_pit.parquet'
KEEP={'dei':['EntityCommonStockSharesOutstanding','EntityPublicFloat'],
      'us-gaap':['WeightedAverageNumberOfSharesOutstandingBasic','WeightedAverageNumberOfDilutedSharesOutstanding','CommonStockSharesOutstanding']}
Z=None
R=os.path.dirname(O)+'/'
def listing():
    me=pd.read_parquet(R+'ticker_snapshots_monthend.parquet',columns=['snap','cik','ticker','active_flag']).dropna(subset=['cik'])
    me=me[me.active_flag!=False].sort_values(['snap','ticker']).drop_duplicates(['snap','cik'])[['snap','cik','ticker']]
    sd=R+'cik_ticker_snapshots/'
    dl=[pd.read_parquet(sd+f,columns=['cik','ticker']).assign(snap=f[:10]).drop_duplicates('cik') for f in sorted(os.listdir(sd)) if f.endswith('.parquet')]
    l=pd.concat([me]+dl,ignore_index=True);l['cik']=l.cik.astype('int64');l['snap_ts']=pd.to_datetime(l.snap)
    return l.sort_values('snap_ts')[['snap_ts','cik','ticker']]
def pit_enrich(d):
    d=d.drop(columns=[c for c in ('ticker','acceptance','avail_basis') if c in d.columns])
    acc=pd.read_parquet(R+'sec_fsds_pit.parquet',columns=['adsh','accepted']).drop_duplicates('adsh').rename(columns={'adsh':'accession','accepted':'acceptance'})
    d=d.merge(acc,on='accession',how='left')
    f2359=(d.filed+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward').dt.tz_convert('UTC')
    a=d.acceptance.dt.tz_localize('America/New_York',ambiguous='NaT',nonexistent='shift_forward').dt.tz_convert('UTC')
    d['available_at']=a.fillna(f2359);d['avail_basis']=a.notna().map({True:'acceptance',False:'filed_2359'})
    d['cik']=d.cik.astype('int64');d=d.sort_values('filed')
    d=pd.merge_asof(d,listing(),left_on='filed',right_on='snap_ts',by='cik',direction='backward').drop(columns='snap_ts')
    d.insert(2,'ticker',d.pop('ticker'))
    return d.sort_values(['cik','concept','filed']).reset_index(drop=True)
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
if __name__=='__main__' and sys.argv[1:]==['--enrich']:
    d=pit_enrich(pd.read_parquet(O));d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    print('rows',len(d),'acceptance',f"{(d.avail_basis=='acceptance').mean():.1%}",'ticker null',f'{d.ticker.isna().mean():.1%}',
          'ticker!=current',f'{(d.ticker.notna()&(d.ticker!=d.ticker_current)).mean():.1%}');sys.exit()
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
    d=pit_enrich(d)
    d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
    print('rows',len(d),'ciks',d.cik.nunique(),'filed',d.filed.min().date(),d.filed.max().date())
    if own:os.remove(Z)
